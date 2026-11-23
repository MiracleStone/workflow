import test from "node:test";
import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { syncBuiltinESMExports } from "node:module";
import path from "node:path";
import { mkdir, readFile, symlink, writeFile } from "node:fs/promises";
import { backendIdentity, backendLaunch } from "../../src/runtime/backend.js";
import { lockRun, parseConfig } from "../../src/runtime/contracts.js";
import { testedCodexVersion } from "../../src/runtime/protocol.js";
import { assertBackendRuntime, backendExecutableHash } from "../../src/runtime/runtime.js";
import { atomicJson, canonical, hash } from "../../src/runtime/util.js";
import { config } from "./config.js";
import { fixture } from "./fixture.js";

function standalone(provider: "pi" | "opencode" | "none" = "pi") {
  const { executable, executableArgs, codexHome, ...rest } = config;
  return { ...rest, profiles: { test: { ...config.profiles.test!, sandbox: "danger-full-access", network: true } },
    backend: provider === "pi" ? { provider, providerId: "test-provider" }
      : provider === "opencode" ? { provider, executable: process.execPath } : { provider } };
}

test("legacy config normalization does not add backend or change its hash", () => {
  const parsed = parseConfig(config);
  const expected = { ...config, stateRoot: path.resolve(config.stateRoot), workspaceRoot: path.resolve(config.workspaceRoot),
    codexHome: path.resolve(config.codexHome), executable: path.resolve(config.executable) };
  assert.deepEqual(parsed, expected);
  assert.equal(Object.hasOwn(parsed, "backend"), false);
  assert.equal(Object.hasOwn(parsed, "codexExecutableOverride"), false);
  assert.equal(hash(canonical(parsed)), hash(canonical(expected)));
});

test("a Codex executable pin preserves account identity and binds the actual version and launch binary", async (t) => {
  const root = await fixture("codex-executable-override"), executable = path.join(root, "codex-pinned.exe");
  const original = parseConfig({ ...config, executable: path.join(root, "historic-codex.exe"), executableArgs: ["app-server"] });
  const bytes = Buffer.from("pinned executable fixture");
  await writeFile(executable, bytes);
  const pinned = parseConfig({ ...original, codexExecutableOverride: { path: executable, sha256: hash(bytes) } });
  const stdout = `codex-cli ${testedCodexVersion}\n`;
  const probe = t.mock.method(childProcess, "spawnSync", (() => ({ pid: 1, output: [null, stdout, ""], stdout, stderr: "", status: 0, signal: null })) as typeof childProcess.spawnSync);
  syncBuiltinESMExports();
  try {
    assert.deepEqual(backendIdentity(pinned), backendIdentity(original));
    assert.equal(pinned.executable, original.executable);
    assert.equal((await backendLaunch(original, root)).executable, original.executable);
    const launch = await backendLaunch(pinned, root);
    assert.equal(launch.executable, executable);
    assert.deepEqual(launch.args, original.executableArgs);
    assert.equal(launch.env.CODEX_HOME, original.codexHome);
    assert.equal(await backendExecutableHash(pinned), hash(bytes));
    assertBackendRuntime(pinned);
    assert.deepEqual(probe.mock.calls[0]?.arguments.slice(0, 2), [executable, ["--version"]]);

    probe.mock.mockImplementation((() => ({ pid: 1, output: [null, "codex-cli 0.0.0", ""], stdout: "codex-cli 0.0.0", stderr: "", status: 0, signal: null })) as typeof childProcess.spawnSync);
    assert.throws(() => assertBackendRuntime(pinned), /codex_version_unsupported/);

    await writeFile(executable, "replacement bytes");
    assert.throws(() => assertBackendRuntime(pinned), /codex_executable_override_sha256_mismatch/);
    assert.equal(probe.mock.callCount(), 2);
    await assert.rejects(backendLaunch(pinned, root), /codex_executable_override_sha256_mismatch/);
    await assert.rejects(backendExecutableHash(pinned), /codex_executable_override_sha256_mismatch/);
  } finally {
    probe.mock.restore();
    syncBuiltinESMExports();
  }
});

test("Codex executable pins reject malformed values, standalone providers and non-file paths", async () => {
  const root = await fixture("codex-executable-override-rejection"), sha256 = "0".repeat(64);
  for (const pin of [null, { path: "relative.exe", sha256 }, { path: root, sha256: "invalid" }, { path: root, sha256, args: [] }])
    assert.throws(() => parseConfig({ ...config, codexExecutableOverride: pin }), /invalid_codex_executable_override/);
  for (const provider of ["pi", "opencode", "none"] as const)
    assert.throws(() => parseConfig({ ...standalone(provider), codexExecutableOverride: { path: root, sha256 } }), /codex_executable_override_requires_codex/);
  for (const file of [root, path.join(root, "missing.exe")]) {
    const pinned = parseConfig({ ...config, codexExecutableOverride: { path: file, sha256 } });
    assert.throws(() => assertBackendRuntime(pinned), /codex_executable_override_not_file/);
    await assert.rejects(backendLaunch(pinned, root), /codex_executable_override_not_file/);
  }
  const directory = path.join(root, "binaries"), alias = path.join(root, "alias");
  await mkdir(directory);
  await writeFile(path.join(directory, "codex.exe"), "pinned executable fixture");
  await symlink(directory, alias, process.platform === "win32" ? "junction" : "dir");
  const pinned = parseConfig({ ...config, codexExecutableOverride: { path: path.join(alias, "codex.exe"), sha256: hash("pinned executable fixture") } });
  assert.throws(() => assertBackendRuntime(pinned), /codex_executable_override_not_file/);
  await assert.rejects(backendLaunch(pinned, root), /codex_executable_override_not_file/);
});

test("native reasoning choices preserve max and ultra in locked profile configuration", () => {
  for (const effort of ["low", "medium", "high", "xhigh", "max", "ultra"]) {
    const parsed = parseConfig({ ...config, profiles: { test: { ...config.profiles.test!, effort } } });
    assert.equal(parsed.profiles.test!.effort, effort);
  }
  assert.throws(() => parseConfig({ ...config, profiles: { test: { ...config.profiles.test!, effort: "automatic" } } }), /invalid_effort/);
});

test("unbounded local config omits work timers and numeric resource requirements", () => {
  const { capacity: _capacity, userReserve: _reserve, observationMaxAgeMs: _observation, maxTurnMs: _timeout, ...settings } = config;
  const local = { ...settings, unboundedExecution: true, templates: { small: {} } };
  const parsed = parseConfig(local);
  assert.equal(parsed.unboundedExecution, true);
  assert.equal(Object.hasOwn(parsed, "maxTurnMs"), false);
  assert.equal(parsed.capacity.diskBytes, 0);
  assert.deepEqual(parsed.templates.small!.minimum.exclusive, []);
  assert.throws(() => parseConfig({ ...local, unboundedExecution: false }), /invalid_unbounded_execution/);
  assert.throws(() => parseConfig({ ...local, artifactBackendFile: path.resolve("artifact.json") }), /unbounded_execution_local_only/);
});

test("standalone backends parse without Codex configuration or executable access", async () => {
  for (const provider of ["pi", "opencode", "none"] as const) {
    const parsed = parseConfig(standalone(provider));
    assert.equal(parsed.backend?.provider, provider);
    assert.equal(parsed.codexHome, parsed.stateRoot);
    assert.equal(parsed.executable, process.execPath);
    assert.deepEqual(parsed.executableArgs, []);
    assert.doesNotThrow(() => assertBackendRuntime(parsed));
    await backendExecutableHash({ ...parsed, executable: "Z:/missing-codex.exe" });
  }
});

test("standalone backends reject unsupported isolation promises", () => {
  for (const provider of ["pi", "opencode"] as const) {
    const raw = standalone(provider);
    assert.throws(() => parseConfig({ ...raw, profiles: config.profiles }), /standalone_policy_unsupported/);
    assert.throws(() => parseConfig({ ...raw, profiles: { test: { ...raw.profiles.test, network: false } } }), /standalone_policy_unsupported/);
  }
});

test("backend parsing rejects unknown providers, fields, and relative paths", () => {
  for (const backend of [{ provider: "other" }, { provider: "pi" }, { provider: "none", executable: process.execPath },
    { provider: "pi", providerId: "test", agentDir: "relative" }, { provider: "opencode", executable: "relative" },
    { provider: "opencode", executable: process.execPath, configFile: "relative" },
    { provider: "opencode", executable: process.execPath, executableArgs: [1] }]) {
    assert.throws(() => parseConfig({ ...standalone(), backend }));
  }
});

test("executable identity reads only the selected backend", async () => {
  assert.equal(await backendExecutableHash(config), hash(await readFile(config.executable)));
  const parsed = parseConfig(standalone("opencode"));
  assert.equal(await backendExecutableHash(parsed), hash(await readFile(process.execPath)));
  assert.notEqual(await backendExecutableHash(parseConfig(standalone("pi"))), await backendExecutableHash(parseConfig(standalone("none"))));
});


test("standalone budgets remain bounded integers without injecting defaults", () => {
  for (const provider of ["pi", "opencode"] as const) {
    const raw = standalone(provider);
    assert.equal(Object.hasOwn(parseConfig(raw).backend!, "maxTokens"), false);
    assert.doesNotThrow(() => parseConfig({ ...raw, backend: { ...raw.backend, maxTokens: 4096, maxSteps: 128 } }));
    for (const budget of [{ maxTokens: 0 }, { maxTokens: 4097 }, { maxTokens: 1.5 }, { maxSteps: 0 }, { maxSteps: 129 }, { maxSteps: 1.5 }])
      assert.throws(() => parseConfig({ ...raw, backend: { ...raw.backend, ...budget } }));
  }
});


test("Pi endpoint overrides require HTTPS and exclude embedded secrets", () => {
  const raw = standalone();
  assert.doesNotThrow(() => parseConfig({ ...raw, backend: { ...raw.backend, baseUrl: "https://example.invalid/v1" } }));
  for (const baseUrl of ["relative", "http://example.invalid", "https://user:secret@example.invalid", "https://example.invalid/#fragment"])
    assert.throws(() => parseConfig({ ...raw, backend: { ...raw.backend, baseUrl } }));
});


test("command-only backend allows command profiles without claiming agent isolation", () => {
  assert.doesNotThrow(() => parseConfig({ ...standalone("none"), profiles: config.profiles }));
});

test("structured output locks a declared local Codex evidence destination", async () => {
  const root = await fixture("structured-output"), source = path.join(root, "source");
  await mkdir(source);
  await writeFile(path.join(source, "prompt.txt"), "Return the draft as structured output.");
  const project = path.join(root, "project.json"), contract = path.join(root, "contract.json");
  await atomicJson(project, { id: "project", root: source, revision: "test", inputs: [] });
  const output = { obligation: "result", schema: { type: "object", additionalProperties: false } };
  const task = { id: "author", dependsOn: [], promptFile: "prompt.txt", cwd: ".", group: "main", profile: "test", role: "planner",
    template: "small", demand: config.templates.small!.minimum, evidence: [{ id: "result", file: ".stage/result.json", independent: true }],
    retries: 0, structuredOutput: output };
  const lock = async (value: unknown, settings = config) => {
    await atomicJson(contract, { id: "draft", tasks: [value] });
    return lockRun("run", project, contract, settings, hash("runtime"));
  };
  assert.deepEqual((await lock(task)).contract.tasks[0]?.structuredOutput, output);
  const writable = { ...task, role: "worker", ephemeral: true, structuredOutput: { ...output, workspaceWrites: true } };
  const writeConfig = { ...config, profiles: { ...config.profiles, test: { ...config.profiles.test!, sandbox: "workspace-write" as const } } };
  assert.deepEqual((await lock(writable, writeConfig)).contract.tasks[0]?.structuredOutput, writable.structuredOutput);
  const retained = { ...writable, ephemeral: undefined, sessionPersistence: "retained", sessionTitle: "Nomi · Develop" };
  const lockedRetained = (await lock(retained, writeConfig)).contract.tasks[0]!;
  assert.equal(lockedRetained.sessionPersistence, "retained");
  assert.equal(lockedRetained.sessionTitle, retained.sessionTitle);
  await assert.rejects(lock({ ...retained, ephemeral: true }, writeConfig), /retained_session_scope_rejected/);
  await assert.rejects(lock({ ...retained, peers: ["other"] }, writeConfig), /retained_session_scope_rejected/);
  await assert.rejects(lock({ ...retained, sessionTitle: "invalid\nname" }, writeConfig), /invalid_session_title/);
  await assert.rejects(lock({ ...writable, ephemeral: undefined }), /structured_output_scope_rejected/);
  await assert.rejects(lock({ ...writable, role: "planner" }), /structured_output_scope_rejected/);
  await assert.rejects(lock({ ...writable, structuredOutput: { ...output, workspaceWrites: false } }), /structured_output_scope_rejected/);
  const readOnly = { ...config, profiles: { ...config.profiles, test: { ...config.profiles.test!, sandbox: "read-only" as const } } };
  await assert.rejects(lock(writable, readOnly), /structured_output_scope_rejected/);
  await assert.rejects(lock({ ...writable, peers: ["other"] }), /ephemeral_session_scope_rejected/);
  await assert.rejects(lock(task, parseConfig(standalone("pi"))), /structured_output_scope_rejected/);
  await assert.rejects(lock({ ...task, structuredOutput: { ...output, obligation: "unbound" } }), /structured_output_scope_rejected/);
  await assert.rejects(lock({ ...task, evidence: [{ ...task.evidence[0], file: ".stage/result.json:other" }] }), /invalid_structured_output_path/);
  await assert.rejects(lock({ ...task, structuredOutput: { ...output, schema: { ...output.schema, description: "x".repeat(16384) } } }),
    /invalid_structured_output_schema/);
});

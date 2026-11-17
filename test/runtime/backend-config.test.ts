import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { lockRun, parseConfig } from "../../src/runtime/contracts.js";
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
  assert.equal(hash(canonical(parsed)), hash(canonical(expected)));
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
  await assert.rejects(lock(task, parseConfig(standalone("pi"))), /structured_output_scope_rejected/);
  await assert.rejects(lock({ ...task, structuredOutput: { ...output, obligation: "unbound" } }), /structured_output_scope_rejected/);
  await assert.rejects(lock({ ...task, evidence: [{ ...task.evidence[0], file: ".stage/result.json:other" }] }), /invalid_structured_output_path/);
  await assert.rejects(lock({ ...task, structuredOutput: { ...output, schema: { ...output.schema, description: "x".repeat(16384) } } }),
    /invalid_structured_output_schema/);
});

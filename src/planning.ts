import { assertWorkflowName, definitionHash, parseWorkflowDefinition, workflowKey } from './definitions';
import { WorkflowNodeRegistry } from './nodeRegistry';
import { isWorkflowNodeType } from './workflowSchema';
import { capabilityHash, capabilityMetadata, type WorkflowRegistry } from './registry';
import { parseRemoteCliTemplate, remoteCliTemplateHash, RemoteCliTemplateRegistry } from './remoteCliTemplates';
import { WorkflowConflictError, type LockedWorkflow, type PlannedWorkflowNode, type WorkflowBinding, type WorkflowCapability, type WorkflowDefinition, type WorkflowPlan, type WorkflowPlanner, type WorkflowPlanPolicy, type WorkflowStore } from './planTypes';
import { assertDataSchema, canonicalJson, cloneJson, contentHash, validateData, type DataSchema, type JsonObject, type JsonValue } from './values';

const HASH = /^sha256:[a-f0-9]{64}$/;
const DEFAULT_LIMITS = { maxNodes: 1000, maxDepth: 16, maxRetries: 3 };
const MAX_ATTEMPTS = 10;
const MAX_DIAGNOSTIC_LENGTH = 2000;

function json<T>(value: T): JsonValue { return value as unknown as JsonValue; }
function copied<T>(value: T): T { return cloneJson(json(value)) as unknown as T; }

function keys(value: object, allowed: readonly string[], label: string): void {
  for (const key of Object.keys(value)) if (!allowed.includes(key)) throw new Error(`${label}: unsupported field ${key}`);
}

function record(value: unknown, label: string): asserts value is Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(`${label} must be an object`);
}

function strings(value: unknown, label: string): asserts value is string[] {
  if (!Array.isArray(value) || value.some((item) => typeof item !== 'string' || !item.trim() || item.length > 256)
    || new Set(value).size !== value.length) throw new Error(`${label} must contain unique, non-empty strings`);
}

function checkedPolicy(input: WorkflowPlanPolicy): WorkflowPlanPolicy {
  const policy = copied(input);
  record(policy, 'Plan policy');
  keys(policy, ['allowedEffects', 'requiredCapabilities', 'maxNodes', 'maxDepth', 'maxRetries'], 'Plan policy');
  strings(policy.allowedEffects, 'allowedEffects');
  if (policy.requiredCapabilities !== undefined) {
    strings(policy.requiredCapabilities, 'requiredCapabilities');
    for (const id of policy.requiredCapabilities) assertWorkflowName(id, 'Required capability');
  }
  for (const [key, minimum, ceiling] of [['maxNodes', 1, 10000], ['maxDepth', 1, 64], ['maxRetries', 0, 100]] as const) {
    const value = policy[key];
    if (value !== undefined && (!Number.isSafeInteger(value) || value < minimum || value > ceiling)) {
      throw new Error(`${key} must be an integer between ${minimum} and ${ceiling}`);
    }
  }
  return policy;
}

function checkedCapabilities(capabilities: WorkflowCapability[]): Map<string, WorkflowCapability> {
  if (!Array.isArray(capabilities) || capabilities.length > 1000) throw new Error('Capabilities must be a bounded array');
  const byId = new Map<string, WorkflowCapability>();
  for (const capability of capabilities) {
    record(capability, 'Capability');
    keys(capability, ['id', 'nodeType', 'version', 'description', 'input', 'output', 'effects', 'resource', 'configSchema', 'recovery', 'reconcile', 'execute'], 'Capability');
    if (capability.nodeType !== undefined && (!isWorkflowNodeType(capability.nodeType) || capability.nodeType === 'sub-workflow')) throw new Error(`Capability ${capability.id} has an invalid nodeType`);
    if (capability.configSchema) assertDataSchema(capability.configSchema, `${capability.id}.configSchema`);
    if (capability.recovery !== undefined && capability.recovery !== 'reconcile') throw new Error(`Capability ${capability.id} has invalid recovery`);
    if (capability.recovery === 'reconcile' && typeof capability.reconcile !== 'function') throw new Error(`Capability ${capability.id} requires reconcile`);
    assertWorkflowName(capability.id, 'Capability id');
    assertWorkflowName(capability.version, `Capability ${capability.id} version`);
    if (typeof capability.description !== 'string' || typeof capability.execute !== 'function') throw new Error(`Capability ${capability.id} requires description and execute`);
    assertDataSchema(capability.input, `${capability.id}.input`);
    assertDataSchema(capability.output, `${capability.id}.output`);
    if (capability.input.type !== 'object') throw new Error(`Capability ${capability.id} input must be an object schema`);
    if (capability.effects !== undefined) strings(capability.effects, `${capability.id}.effects`);
    if (capability.resource !== undefined && (typeof capability.resource !== 'string' || !capability.resource.trim() || capability.resource.length > 256)) throw new Error(`Capability ${capability.id} has invalid resource`);
    if (byId.has(capability.id)) throw new Error(`Duplicate capability ${capability.id}`);
    // Validate every metadata field as portable JSON, independently of execute.
    capabilityMetadata(capability);
    byId.set(capability.id, capability);
  }
  new WorkflowNodeRegistry([...byId.values()]);
  return byId;
}

function capabilityId(node: PlannedWorkflowNode): string | null {
  return node.type === 'sub-workflow' ? null : node.type === 'code' ? node.function! : node.runner ?? node.type;
}

function assertCapabilityType(node: PlannedWorkflowNode, capability: WorkflowCapability): void {
  const category = capability.nodeType;
  if (category ? category !== node.type : !['code', 'llm', 'agent'].includes(node.type)) throw new Error(`${node.name}: capability ${capability.id} cannot execute node type ${node.type}`);
  if (node.config !== undefined && !capability.configSchema) throw new Error(`${node.name}: capability does not declare configSchema`);
  if (capability.configSchema) { const errors = validateData(node.config ?? {}, capability.configSchema); if (errors.length) throw new Error(errors.join('\n')); }
}

function limits(policy: WorkflowPlanPolicy): typeof DEFAULT_LIMITS {
  return { maxNodes: policy.maxNodes ?? DEFAULT_LIMITS.maxNodes, maxDepth: policy.maxDepth ?? DEFAULT_LIMITS.maxDepth,
    maxRetries: policy.maxRetries ?? DEFAULT_LIMITS.maxRetries };
}

function checkNodeLimits(node: PlannedWorkflowNode, policy: WorkflowPlanPolicy, label: string): void {
  if ((node.type === 'llm' || node.type === 'agent') && (!node.prompt || typeof node.prompt.template !== 'string' || !node.prompt.template.trim())) {
    throw new Error(`${label}: portable LLM nodes require a prompt with a non-empty template`);
  }
  const retries = node.retry?.attempts ?? 0;
  if (!Number.isSafeInteger(retries) || retries < 0 || retries > limits(policy).maxRetries) throw new Error(`${label}: retry.attempts exceeds maxRetries ${limits(policy).maxRetries}`);
  const delays = node.retry?.backoff_ms;
  if (delays !== undefined && (!Array.isArray(delays) || delays.length > retries || delays.some((delay) => !Number.isSafeInteger(delay) || delay < 0 || delay > 86_400_000))) {
    throw new Error(`${label}: backoff_ms requires at most one bounded nonnegative delay per retry`);
  }
  if (node.timeout_ms !== undefined && (!Number.isSafeInteger(node.timeout_ms) || node.timeout_ms < 1 || node.timeout_ms > 86_400_000)) throw new Error(`${label}: invalid timeout_ms`);
}

function schemaAtPath(schema: DataSchema | undefined, path: readonly string[], label: string): DataSchema | undefined {
  let current = schema;
  for (const part of path) {
    if (!current) return undefined;
    if (current.type === 'object') {
      const next: DataSchema | undefined = current.properties?.[part];
      if (!next && current.additionalProperties === false) throw new Error(`${label}: unknown binding path ${part}`);
      current = next;
    } else if (current.type === 'array' && /^(0|[1-9]\d*)$/.test(part)) current = current.items;
    else throw new Error(`${label}: cannot select binding path ${part} from ${current.type}`);
  }
  return current;
}

function bindingSchema(binding: WorkflowBinding, input: DataSchema, outputs: Map<string, DataSchema>, label: string): DataSchema | undefined {
  if ('value' in binding) return undefined;
  try {
    const source = 'input' in binding
      ? schemaAtPath(input, [binding.input], label)
      : outputs.get(binding.node);
    return schemaAtPath(source, binding.path ?? [], label);
  } catch (error) {
    if ('fallback' in binding) return undefined;
    throw error;
  }
}

function checkBinding(binding: WorkflowBinding, target: DataSchema | undefined, input: DataSchema, outputs: Map<string, DataSchema>, label: string): void {
  if ('value' in binding) {
    if (target) {
      const errors = validateData(binding.value, target, label);
      if (errors.length) throw new Error(errors.join('\n'));
    }
    return;
  }
  const source = bindingSchema(binding, input, outputs, label);
  if ('fallback' in binding && target) {
    const errors = validateData(binding.fallback, target, `${label}.fallback`);
    if (errors.length) throw new Error(errors.join('\n'));
  }
  if (source && target && source.type !== target.type && !(source.type === 'integer' && target.type === 'number')) {
    throw new Error(`${label}: binding type ${source.type} does not match ${target.type}`);
  }
}

function checkBindings(bindings: Record<string, WorkflowBinding>, target: DataSchema, input: DataSchema, outputs: Map<string, DataSchema>, label: string): void {
  for (const name of target.required ?? []) {
    if (!Object.hasOwn(bindings, name)) throw new Error(`${label}: missing required input ${name}`);
  }
  for (const [name, binding] of Object.entries(bindings)) {
    const targetProperty = target.properties?.[name];
    if (!targetProperty && target.additionalProperties === false) throw new Error(`${label}: unknown input ${name}`);
    checkBinding(binding, targetProperty, input, outputs, `${label}.${name}`);
  }
  // Literal-only objects can be checked in full, including root enum constraints.
  if (Object.values(bindings).every((binding) => 'value' in binding)) {
    const value = Object.fromEntries(Object.entries(bindings).map(([name, binding]) => [name, (binding as { value: JsonValue }).value]));
    const errors = validateData(value, target, label);
    if (errors.length) throw new Error(errors.join('\n'));
  }
}

function checkDataFlow(locked: LockedWorkflow, all: Record<string, LockedWorkflow>, capabilities: Map<string, WorkflowCapability>): void {
  const definition = locked.definition;
  const outputs = new Map<string, DataSchema>();
  for (const node of definition.nodes) {
    const id = capabilityId(node);
    const output = id ? capabilities.get(id)!.output : all[locked.children[node.name]!]!.definition.output;
    outputs.set(node.name, output);
  }
  for (const node of definition.nodes) {
    const id = capabilityId(node);
    const capabilityInput = id ? capabilities.get(id)!.input : all[locked.children[node.name]!]!.definition.input;
    const template = node.type === 'remote-cli' ? locked.remoteCliTemplates?.[node.name] : undefined;
    const input = template?.definition.input ?? capabilityInput;
    let bindings = node.inputs ?? {};
    if ((node.type === 'llm' || node.type === 'agent')) {
      if (['prompt', 'tools', 'produces'].some((name) => Object.hasOwn(bindings, name))) throw new Error(`${definition.name}.${node.name}: inputs cannot override prompt, tools or produces`);
      bindings = { ...bindings, prompt: { value: json(node.prompt!) }, tools: { value: json(node.tools ?? []) },
        ...(node.produces !== undefined ? { produces: { value: json(node.produces) } } : {}) };
    }
    if (node.config !== undefined) {
      if (Object.hasOwn(bindings, 'config')) throw new Error(`${node.name}: inputs cannot override config`);
      bindings = { ...bindings, config: { value: node.config } };
    }
    checkBindings(bindings, input, definition.input, outputs, `${definition.name}.${node.name}`);
    if (template) checkBindings(template.definition.inputs, capabilityInput, template.definition.input, new Map(), `${definition.name}.${node.name}.template`);
    if (node.when) bindingSchema(node.when.binding, definition.input, outputs, `${definition.name}.${node.name}.when`);
  }
  checkBindings(definition.outputs, definition.output, definition.input, outputs, `${definition.name}.outputs`);
}

/** A conditional dependency can skip a node even when that node has no when. */
function unconditionallyReachable(definition: WorkflowDefinition, name: string, memo: Map<string, boolean>, seen = new Set<string>()): boolean {
  if (memo.has(name)) return memo.get(name)!;
  if (seen.has(name)) return false;
  const node = definition.nodes.find((candidate) => candidate.name === name);
  const trigger = node?.trigger_rule;
  if (!node || node.when || (trigger !== undefined && trigger !== 'all_success')) { memo.set(name, false); return false; }
  const path = new Set(seen).add(name);
  const result = (node.depends_on ?? []).every((dependency) => unconditionallyReachable(definition, dependency, memo, path));
  memo.set(name, result);
  return result;
}

function validateClosure(plan: WorkflowPlan, capabilities: Map<string, WorkflowCapability>): void {
  const bounds = limits(plan.policy);
  const usedWorkflows = new Set<string>(), usedCapabilities = new Set<string>(), requiredWitnesses = new Set<string>();
  let count = 0;
  const walk = (key: string, depth: number, ancestors: Set<string>, unconditional: boolean, multiplicity = 1): void => {
    if (depth > bounds.maxDepth) throw new Error(`Workflow closure exceeds maxDepth ${bounds.maxDepth}`);
    if (ancestors.has(key)) throw new Error(`Recursive workflow cycle at ${key}`);
    const locked = plan.workflows[key];
    if (!locked) throw new Error(`Missing locked workflow ${key}`);
    usedWorkflows.add(key);
    const path = new Set(ancestors).add(key);
    const childNames: string[] = [];
    const templateNames: string[] = [];
    const unconditionalNodes = new Map<string, boolean>();
    for (const node of locked.definition.nodes) {
      if ((count += multiplicity) > bounds.maxNodes) throw new Error(`Workflow closure exceeds maxNodes ${bounds.maxNodes}`);
      checkNodeLimits(node, plan.policy, `${key}/${node.name}`);
      const guaranteed = unconditional && unconditionallyReachable(locked.definition, node.name, unconditionalNodes);
      const id = capabilityId(node);
      if (id) {
        const capability = capabilities.get(id), frozen = plan.capabilities[id];
        if (!capability || !frozen) throw new Error(`Unavailable capability ${id}`);
        assertCapabilityType(node, capability);
        if (node.type === 'remote-cli' && node.template) {
          templateNames.push(node.name);
          const template = locked.remoteCliTemplates?.[node.name];
          if (!template || template.definition.name !== node.template.name || template.definition.version !== node.template.version) throw new Error(`${key}/${node.name}: invalid locked remote CLI template`);
        }
        for (const effect of capability.effects ?? []) if (!plan.policy.allowedEffects.includes(effect)) throw new Error(`Capability ${id} requires unauthorized effect ${effect}`);
        usedCapabilities.add(id);
        if (guaranteed) requiredWitnesses.add(id);
      } else {
        childNames.push(node.name);
        const childKey = locked.children[node.name];
        const child = childKey ? plan.workflows[childKey] : undefined;
        if (!child || child.definition.name !== node.subworkflow?.name
          || (node.subworkflow.version && child.definition.version !== node.subworkflow.version)) throw new Error(`${key}/${node.name}: invalid locked child`);
        walk(childKey!, depth + 1, path, guaranteed, multiplicity * (node.repeat?.max_iterations ?? 1));
      }
    }
    if (Object.keys(locked.children).some((name) => !childNames.includes(name))) throw new Error(`${key}: unexpected locked child`);
    if (Object.keys(locked.remoteCliTemplates ?? {}).some((name) => !templateNames.includes(name))) throw new Error(`${key}: unexpected locked remote CLI template`);
    checkDataFlow(locked, plan.workflows, capabilities);
  };
  walk(plan.root, 1, new Set(), true);
  if (Object.keys(plan.workflows).some((key) => !usedWorkflows.has(key))) throw new Error('Plan contains unreachable workflows');
  if (Object.keys(plan.capabilities).some((key) => !usedCapabilities.has(key))) throw new Error('Plan contains unused capability locks');
  for (const id of plan.policy.requiredCapabilities ?? []) {
    if (!requiredWitnesses.has(id)) throw new Error(`Required capability ${id} has no unconditional execution path`);
  }
}

function hashPlan(plan: Omit<WorkflowPlan, 'hash'>): string { return contentHash(canonicalJson(json(plan))); }

export async function compileWorkflowPlan(yaml: string, options: {
  registry: WorkflowRegistry; capabilities: WorkflowCapability[]; policy: WorkflowPlanPolicy;
  remoteCliTemplates?: RemoteCliTemplateRegistry;
}): Promise<WorkflowPlan> {
  const policy = checkedPolicy(options.policy), capabilities = checkedCapabilities(options.capabilities);
  const root = parseWorkflowDefinition(yaml);
  const remoteCliTemplates = options.remoteCliTemplates ?? new RemoteCliTemplateRegistry(options.registry.store);
  const workflows: Record<string, LockedWorkflow> = {}, lockedCapabilities: WorkflowPlan['capabilities'] = {};
  const visit = async (definition: WorkflowDefinition, yamlRef: string, ancestors: Set<string>, depth: number): Promise<string> => {
    const key = workflowKey(definition.name, definition.version);
    if (ancestors.has(key)) throw new Error(`Recursive workflow cycle at ${key}`);
    if (depth > limits(policy).maxDepth) throw new Error(`Workflow closure exceeds maxDepth ${limits(policy).maxDepth}`);
    const hash = definitionHash(definition);
    if (workflows[key]) {
      if (workflows[key]!.hash !== hash) throw new Error(`Workflow ${key} resolves to conflicting definitions`);
      return key;
    }
    const children: Record<string, string> = {};
    workflows[key] = { definition, yamlRef, hash, children };
    const path = new Set(ancestors).add(key);
    for (const node of definition.nodes) {
      checkNodeLimits(node, policy, `${key}/${node.name}`);
      const id = capabilityId(node);
      if (id) {
        const capability = capabilities.get(id);
        if (!capability) throw new Error(`Unavailable capability ${id}`);
        assertCapabilityType(node, capability);
        if (node.type === 'remote-cli' && node.template) {
          const template = await remoteCliTemplates.resolve(node.template.name, node.template.version);
          const artifact = await remoteCliTemplates.store.getArtifact(template.yamlRef);
          if (await options.registry.store.putArtifact(artifact) !== template.yamlRef) throw new Error('Remote CLI template artifact changed during compilation');
          workflows[key]!.remoteCliTemplates ??= {};
          workflows[key]!.remoteCliTemplates![node.name] = template;
        }
        for (const effect of capability.effects ?? []) if (!policy.allowedEffects.includes(effect)) throw new Error(`Capability ${id} requires unauthorized effect ${effect}`);
        lockedCapabilities[id] = { id, version: capability.version, hash: capabilityHash(capability) };
      } else {
        const child = await options.registry.resolve(node.subworkflow!.name!, node.subworkflow!.version);
        children[node.name] = await visit(child.definition, child.yamlRef, path, depth + 1);
      }
    }
    return key;
  };
  const yamlRef = await options.registry.store.putArtifact(yaml);
  const rootKey = await visit(root, yamlRef, new Set(), 1);
  const body = { formatVersion: 1 as const, root: rootKey, workflows, capabilities: lockedCapabilities, policy };
  const plan: WorkflowPlan = { ...body, hash: hashPlan(body) };
  validateClosure(plan, capabilities);
  for (const id of Object.keys(lockedCapabilities)) await options.registry.store.putArtifact(canonicalJson(json(capabilityMetadata(capabilities.get(id)!))));
  await options.registry.store.putArtifact(canonicalJson(json(body)));
  await verifyWorkflowPlan(plan, { store: options.registry.store, capabilities: options.capabilities });
  return copied(plan);
}

/** Verify hashes and authorization again when accepting persisted plans. */
export async function verifyWorkflowPlan(plan: WorkflowPlan, options: { store: WorkflowStore; capabilities: WorkflowCapability[] }): Promise<void> {
  const candidate = copied(plan);
  record(candidate, 'Plan');
  keys(candidate, ['formatVersion', 'root', 'workflows', 'capabilities', 'policy', 'hash'], 'Plan');
  if (candidate.formatVersion !== 1 || typeof candidate.root !== 'string' || typeof candidate.hash !== 'string' || !HASH.test(candidate.hash)) throw new Error('Unknown or invalid workflow plan format');
  record(candidate.workflows, 'Plan workflows'); record(candidate.capabilities, 'Plan capabilities');
  candidate.policy = checkedPolicy(candidate.policy);
  const { hash, ...body } = candidate;
  if (hashPlan(body) !== hash) throw new Error('Workflow plan hash mismatch');
  const capabilities = checkedCapabilities(options.capabilities);
  for (const [key, locked] of Object.entries(candidate.workflows)) {
    record(locked, `Locked workflow ${key}`);
    keys(locked, ['definition', 'yamlRef', 'hash', 'children', 'remoteCliTemplates'], `Locked workflow ${key}`);
    record(locked.definition, `Locked definition ${key}`); record(locked.children, `Locked children ${key}`);
    if (typeof locked.yamlRef !== 'string' || !HASH.test(locked.yamlRef) || typeof locked.hash !== 'string' || !HASH.test(locked.hash)) throw new Error(`Invalid workflow hashes for ${key}`);
    if (Object.values(locked.children).some((value) => typeof value !== 'string')) throw new Error(`Invalid locked children for ${key}`);
    const yaml = await options.store.getArtifact(locked.yamlRef);
    if (contentHash(yaml) !== locked.yamlRef) throw new Error(`Workflow artifact hash mismatch for ${key}`);
    const parsed = parseWorkflowDefinition(yaml, { name: locked.definition.name, version: locked.definition.version });
    if (workflowKey(parsed.name, parsed.version) !== key || definitionHash(parsed) !== locked.hash || definitionHash(locked.definition) !== locked.hash) throw new Error(`Workflow definition hash mismatch for ${key}`);
    if (locked.remoteCliTemplates !== undefined) {
      record(locked.remoteCliTemplates, `Locked remote CLI templates ${key}`);
      for (const [nodeName, template] of Object.entries(locked.remoteCliTemplates)) {
        record(template, `Locked remote CLI template ${key}/${nodeName}`);
        keys(template, ['definition', 'yamlRef', 'hash'], `Locked remote CLI template ${key}/${nodeName}`);
        record(template.definition, 'Remote CLI template definition');
        if (typeof template.yamlRef !== 'string' || !HASH.test(template.yamlRef) || typeof template.hash !== 'string' || !HASH.test(template.hash)) throw new Error('Invalid remote CLI template hashes');
        const source = await options.store.getArtifact(template.yamlRef);
        if (contentHash(source) !== template.yamlRef) throw new Error(`Remote CLI template artifact hash mismatch for ${key}/${nodeName}`);
        const definition = parseRemoteCliTemplate(source, { name: template.definition.name, version: template.definition.version });
        if (remoteCliTemplateHash(definition) !== template.hash || remoteCliTemplateHash(template.definition) !== template.hash) throw new Error(`Remote CLI template definition hash mismatch for ${key}/${nodeName}`);
      }
    }
  }
  for (const [id, locked] of Object.entries(candidate.capabilities)) {
    record(locked, `Locked capability ${id}`);
    keys(locked, ['id', 'version', 'hash'], `Locked capability ${id}`);
    const capability = capabilities.get(id);
    if (locked.id !== id || !capability || capability.version !== locked.version || capabilityHash(capability) !== locked.hash) throw new Error(`Capability ${id} version or metadata hash mismatch`);
    const metadata = await options.store.getArtifact(locked.hash);
    if (contentHash(metadata) !== locked.hash || metadata !== canonicalJson(json(capabilityMetadata(capability)))) throw new Error(`Capability ${id} metadata artifact mismatch`);
  }
  validateClosure(candidate, capabilities);
  const artifact = await options.store.getArtifact(hash);
  if (contentHash(artifact) !== hash || artifact !== canonicalJson(json(body))) throw new Error('Workflow plan artifact mismatch');
}

function abort(signal?: AbortSignal): void {
  if (signal?.aborted) { const error = new Error('Workflow planning aborted'); error.name = 'AbortError'; throw error; }
}

function diagnostic(error: unknown): string {
  return (error instanceof Error ? error.message : String(error)).slice(0, MAX_DIAGNOSTIC_LENGTH);
}

export async function planWorkflow(options: {
  planner: WorkflowPlanner; task: string; input: JsonObject; constraints?: string[]; registry: WorkflowRegistry;
  capabilities: WorkflowCapability[]; policy: WorkflowPlanPolicy; signal?: AbortSignal; maxAttempts?: number | null;
  shouldRetry?: (failure: unknown) => boolean;
  remoteCliTemplates?: RemoteCliTemplateRegistry;
}): Promise<{ plan: WorkflowPlan; yaml: string; rationale: string; attempts: number }> {
  abort(options.signal);
  const policy = checkedPolicy(options.policy), capabilities = checkedCapabilities(options.capabilities);
  const input = copied(options.input); record(input, 'Planning input');
  if (typeof options.task !== 'string' || !options.task.trim() || options.task.length > 100_000) throw new Error('Planning requires a bounded task description');
  const constraints = copied(options.constraints ?? []);
  if (!Array.isArray(constraints) || constraints.some((item) => typeof item !== 'string' || item.length > 20_000) || constraints.length > 100) throw new Error('Invalid planning constraints');
  const maxAttempts = options.maxAttempts === undefined ? 3 : options.maxAttempts;
  if (maxAttempts !== null && (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > MAX_ATTEMPTS)) {
    throw new Error(`Planning maxAttempts must be between 1 and ${MAX_ATTEMPTS}`);
  }
  const workflows = await options.registry.search(options.task, 20);
  const remoteCliTemplates = options.remoteCliTemplates ?? new RemoteCliTemplateRegistry(options.registry.store);
  const cliCatalog = await remoteCliTemplates.list();
  let diagnostics: string[] = [], previousYaml: string | undefined;
  for (let attempt = 1; maxAttempts === null || attempt <= maxAttempts; attempt += 1) {
    abort(options.signal);
    let proposal: { yaml: string; rationale: string } | undefined;
    let plan: WorkflowPlan | undefined, failure: unknown;
    try {
      proposal = await options.planner.plan({ task: options.task, input: copied(input), constraints: [...constraints], policy: copied(policy),
        capabilities: [...capabilities.values()].map((capability) => capabilityMetadata(capability)), workflows: copied(workflows), remoteCliTemplates: copied(cliCatalog),
        diagnostics: [...diagnostics], ...(previousYaml === undefined ? {} : { previousYaml }), ...(options.signal ? { signal: options.signal } : {}) });
      abort(options.signal);
      if (!proposal || typeof proposal.yaml !== 'string' || typeof proposal.rationale !== 'string' || proposal.rationale.length > 20_000) throw new Error('Planner must return YAML and a bounded rationale');
      plan = await compileWorkflowPlan(proposal.yaml, { registry: options.registry, capabilities: options.capabilities, policy, remoteCliTemplates });
      const errors = validateData(input, plan.workflows[plan.root]!.definition.input, 'Planning input');
      if (errors.length) throw new Error(errors.join('\n'));
      abort(options.signal);
      await options.registry.register(proposal.yaml, { activate: false });
    } catch (error) {
      abort(options.signal);
      failure = error;
    }
    const feedback = failure ? [diagnostic(failure)] : [];
    const artifact = { formatVersion: 1, task: options.task, input, constraints, policy, attempt,
      proposal: typeof proposal?.yaml === 'string' ? proposal.yaml : null,
      rationale: typeof proposal?.rationale === 'string' ? proposal.rationale : null,
      diagnostics: feedback, ...(plan && !failure ? { planHash: plan.hash } : {}) };
    const ref = await options.registry.store.putArtifact(canonicalJson(json(artifact)));
    const key = `planning/${ref.slice(7)}`;
    try { await options.registry.store.compareAndSwap(key, null, { ref }); }
    catch (error) { if (!(error instanceof WorkflowConflictError) || !(await options.registry.store.read(key))) throw error; }
    abort(options.signal);
    if (!failure && plan && proposal) return { plan, yaml: proposal.yaml, rationale: proposal.rationale, attempts: attempt };
    if (failure && options.shouldRetry && !options.shouldRetry(failure)) throw failure;
    diagnostics = feedback;
    previousYaml = typeof proposal?.yaml === 'string' ? proposal.yaml.slice(0, 1_000_000) : undefined;
  }
  throw new Error(`Workflow planning failed after ${maxAttempts} attempts: ${diagnostics.join('\n')}`);
}

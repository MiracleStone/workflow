import { parse, stringify } from 'yaml';

import type { PlannedWorkflowNode, WorkflowBinding, WorkflowDefinition } from './planTypes';
import { assertDataSchema, canonicalJson, cloneJson, contentHash, type JsonObject, type JsonValue } from './values';
import { validateWorkflowYaml } from './validateWorkflow';

export function workflowKey(name: string, version: string): string { return `${name}@${version}`; }

export function assertWorkflowName(value: unknown, label: string): asserts value is string {
  if (typeof value !== 'string' || !/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$/.test(value)
    || ['__proto__', 'prototype', 'constructor'].includes(value)) throw new Error(`${label} must be a safe, non-empty identifier`);
}

export function definitionHash(definition: WorkflowDefinition): string {
  return contentHash(canonicalJson(definition as unknown as JsonValue));
}

export function assertWorkflowBinding(value: unknown, label: string): asserts value is WorkflowBinding {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(`${label} requires an input, node, or value binding`);
  const binding = value as Record<string, unknown>;
  const kinds = ['input', 'node', 'value'].filter((key) => Object.hasOwn(binding, key));
  if (kinds.length !== 1 || Object.keys(binding).some((key) => ![kinds[0], 'path', 'fallback'].includes(key))) throw new Error(`${label} has an invalid binding`);
  if (kinds[0] !== 'value') assertWorkflowName(binding[kinds[0]!], label);
  if (binding.path !== undefined && (!Array.isArray(binding.path) || binding.path.some((part) => typeof part !== 'string' || ['__proto__', 'prototype', 'constructor'].includes(part)))) throw new Error(`${label}.path must contain safe property names`);
  if (kinds[0] === 'value' && (binding.path !== undefined || binding.fallback !== undefined)) throw new Error(`${label}: literal bindings cannot have a path or fallback`);
}

/** The same node vocabulary as loadWorkflow, with explicit portable data flow. */
export function parseWorkflowDefinition(yaml: string, identity?: { name?: string; version?: string }): WorkflowDefinition {
  if (typeof yaml !== 'string' || yaml.length > 1_000_000) throw new Error('Workflow YAML exceeds the 1 MB limit');
  const raw = cloneJson(parse(yaml) as JsonValue);
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw new Error('Workflow definition must be a mapping');
  const nodes = raw.nodes;
  if (!Array.isArray(nodes) || nodes.length > 1000) throw new Error('Workflow requires at most 1000 nodes');
  const data = raw as JsonObject;
  for (const field of ['name', 'id', 'version']) {
    if (Object.hasOwn(data, field)) assertWorkflowName(data[field], `Workflow ${field}`);
  }
  if (data.name !== undefined && data.id !== undefined && data.name !== data.id) {
    throw new Error('Workflow name and id must identify the same workflow');
  }
  const declaredName = data.name ?? data.id;
  const name = identity?.name ?? declaredName;
  const version = identity?.version ?? data.version ?? '1';
  assertWorkflowName(name, 'Workflow name');
  assertWorkflowName(version, 'Workflow version');
  if ((identity?.name !== undefined && declaredName !== undefined && identity.name !== declaredName)
    || (identity?.version !== undefined && data.version !== undefined && identity.version !== data.version)) {
    throw new Error('Workflow identity does not match its YAML');
  }
  const requestedTools = nodes.flatMap((node) => node && typeof node === 'object' && !Array.isArray(node)
    ? Array.isArray(node.tools) ? node.tools as string[] : typeof node.tools === 'string' ? [node.tools] : [] : []);
  const errors = validateWorkflowYaml(yaml, {
    codeOps: new Set(nodes.flatMap((node) => node && typeof node === 'object' && !Array.isArray(node) && typeof node.function === 'string' ? [node.function] : [])),
    toolNames: new Set(requestedTools), toolSets: new Set(), staticKeys: new Set(), dynamicRefPrefixes: [], validateReferences: false,
    namedWorkflows: new Set(nodes.flatMap((node) => {
      const sub = node && typeof node === 'object' && !Array.isArray(node) ? node.subworkflow : null;
      return sub && typeof sub === 'object' && !Array.isArray(sub) && typeof sub.name === 'string' ? [sub.name] : [];
    })),
  });
  if (errors.length) throw new Error(errors.join('\n'));
  const input = data.input ?? { type: 'object' };
  const output = data.output ?? { type: 'object' };
  assertDataSchema(input, 'workflow.input');
  assertDataSchema(output, 'workflow.output');
  if (input.type !== 'object' || output.type !== 'object') throw new Error('Workflow input and output must be object schemas');
  const outputs = data.outputs ?? {};
  if (!outputs || typeof outputs !== 'object' || Array.isArray(outputs)) throw new Error('Workflow outputs must be a mapping');
  const byName = new Map<string, PlannedWorkflowNode>();
  for (const value of nodes) {
    const node = value as unknown as PlannedWorkflowNode;
    assertWorkflowName(node.name, 'Node name');
    // These live-context controls are not portable; use explicit condition/data bindings.
    if (Object.hasOwn(node, 'loop') || Object.hasOwn(node, 'max_attempts') || Object.hasOwn(node, 'max_ask_user')) throw new Error(`${node.name}: portable plans use explicit nodes, retry, and when instead of live-context controls`);
    if (node.type === 'code') {
      assertWorkflowName(node.function, `${node.name}.function`);
      if (node.subworkflow || node.runner || node.prompt || node.tools || node.template) throw new Error(`${node.name}: code node contains fields for another node type`);
    } else if (node.type === 'llm' || node.type === 'agent') {
      assertWorkflowName(node.runner ?? node.type, `${node.name}.runner`);
      if (node.function || node.subworkflow || node.template) throw new Error(`${node.name}: llm node contains fields for another node type`);
    } else if (node.type === 'remote-cli') {
      assertWorkflowName(node.runner ?? 'remote-cli', `${node.name}.runner`);
      if (['function', 'subworkflow', 'prompt', 'tools', 'produces'].some((field) => Object.hasOwn(node, field))) throw new Error(`${node.name}: remote-cli node contains fields for another node type`);
      if (Object.hasOwn(node, 'template')) {
        if (!node.template || typeof node.template !== 'object' || Array.isArray(node.template)) throw new Error(`${node.name}.template must be a version-pinned template reference`);
        assertWorkflowName(node.template.name, `${node.name}.template.name`);
        assertWorkflowName(node.template.version, `${node.name}.template.version`);
      }
    } else if (node.type === 'sub-workflow') {
      if (node.function || node.runner || node.prompt || node.tools || node.template) throw new Error(`${node.name}: sub-workflow contains fields for another node type`);
      if (node.subworkflow?.source !== 'named') throw new Error(`${node.name}: portable sub-workflows must resolve a named registry definition`);
      assertWorkflowName(node.subworkflow.name, `${node.name}.subworkflow.name`);
      if (node.subworkflow.version) assertWorkflowName(node.subworkflow.version, `${node.name}.subworkflow.version`);
    }
    if (!['code', 'llm', 'agent', 'sub-workflow', 'remote-cli'].includes(node.type)) {
      assertWorkflowName(node.runner ?? node.type, `${node.name}.runner`);
      if (node.function || node.subworkflow || node.prompt || node.tools || node.template) throw new Error(`${node.name}: custom node contains reserved execution fields`);
    }
    if (node.config !== undefined && ['code', 'llm', 'agent', 'sub-workflow', 'remote-cli'].includes(node.type)) throw new Error(`${node.name}: config is for registered custom node types`);
    if (node.repeat) {
      if (node.type !== 'sub-workflow' || !Number.isSafeInteger(node.repeat.max_iterations) || node.repeat.max_iterations < 1 || node.repeat.max_iterations > 1000
        || Object.keys(node.repeat).some((key) => !['max_iterations', 'until'].includes(key))) throw new Error(`${node.name}: repeat requires a bounded sub-workflow`);
      if (!node.repeat.until || !Object.hasOwn(node.repeat.until, 'equals') || Object.keys(node.repeat.until).some((key) => !['binding', 'equals'].includes(key))) throw new Error(`${node.name}: repeat.until requires binding and equals`);
      assertWorkflowBinding(node.repeat.until.binding, `${node.name}.repeat.until`);
      if ('node' in node.repeat.until.binding) throw new Error(`${node.name}: repeat.until must bind to child output through input`);
    }
    for (const [key, binding] of Object.entries(node.inputs ?? {})) {
      assertWorkflowName(key, `${node.name} input key`);
      assertWorkflowBinding(binding, `${node.name}.inputs.${key}`);
    }
    if (node.when) {
      if (Object.keys(node.when).some((key) => !['binding', 'equals'].includes(key)) || !Object.hasOwn(node.when, 'equals')) throw new Error(`${node.name}.when requires binding and equals`);
      assertWorkflowBinding(node.when.binding, `${node.name}.when.binding`);
    }
    byName.set(node.name, node);
  }
  const ancestors = (name: string): Set<string> => {
    const found = new Set<string>();
    const queue = [...(byName.get(name)?.depends_on ?? [])];
    while (queue.length) { const next = queue.pop()!; if (!found.has(next)) { found.add(next); queue.push(...(byName.get(next)?.depends_on ?? [])); } }
    return found;
  };
  const checkReference = (binding: WorkflowBinding, label: string, allowed: Set<string>): void => {
    if ('node' in binding && !allowed.has(binding.node)) throw new Error(`${label}: node ${binding.node} must be an upstream dependency`);
    if ('input' in binding && input.additionalProperties === false && !Object.hasOwn(input.properties ?? {}, binding.input)) throw new Error(`${label}: unknown workflow input ${binding.input}`);
  };
  for (const node of byName.values()) {
    for (const binding of Object.values(node.inputs ?? {})) checkReference(binding, node.name, ancestors(node.name));
    if (node.when) checkReference(node.when.binding, node.name, ancestors(node.name));
  }
  for (const [key, binding] of Object.entries(outputs)) {
    assertWorkflowName(key, 'Output key'); assertWorkflowBinding(binding, `outputs.${key}`);
    checkReference(binding, `outputs.${key}`, new Set(byName.keys()));
  }
  const definition: WorkflowDefinition = {
    name, version, description: typeof data.description === 'string' ? data.description : name,
    input, output, outputs: outputs as unknown as Record<string, WorkflowBinding>, nodes: nodes as unknown as PlannedWorkflowNode[],
  };
  if (data.tags) definition.tags = data.tags as string[];
  if (typeof data.applicability === 'string') definition.applicability = data.applicability;
  return definition;
}

export function serializeWorkflowDefinition(definition: WorkflowDefinition): string {
  return stringify(cloneJson(definition as unknown as JsonValue));
}

export function resolveBinding(binding: WorkflowBinding, input: JsonObject, outputs: Record<string, JsonValue>): JsonValue {
  let value: JsonValue | undefined = 'value' in binding ? binding.value : 'input' in binding ? input[binding.input] : outputs[binding.node];
  for (const part of 'path' in binding ? binding.path ?? [] : []) {
    if (value === null || typeof value !== 'object' || !Object.hasOwn(value, part)) { value = undefined; break; }
    value = (value as JsonObject)[part];
  }
  if (value === undefined && 'fallback' in binding) return cloneJson(binding.fallback!);
  if (value === undefined) throw new Error(`Binding is unavailable: ${JSON.stringify(binding)}`);
  return cloneJson(value);
}

export function resolveBindings(bindings: Record<string, WorkflowBinding>, input: JsonObject, outputs: Record<string, JsonValue>): JsonObject {
  return Object.fromEntries(Object.entries(bindings).map(([key, binding]) => [key, resolveBinding(binding, input, outputs)]));
}

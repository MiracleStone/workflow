import { parse, stringify } from 'yaml';

import { assertWorkflowBinding, assertWorkflowName, workflowKey } from './definitions';
import { WorkflowConflictError, type RegisteredRemoteCliTemplate, type RemoteCliTemplateDefinition, type WorkflowStore } from './planTypes';
import { assertDataSchema, canonicalJson, cloneJson, contentHash, type JsonValue } from './values';

const HASH = /^sha256:[0-9a-f]{64}$/;

export function remoteCliTemplateHash(definition: RemoteCliTemplateDefinition): string {
  return contentHash(canonicalJson(definition as unknown as JsonValue));
}

/** CLI templates cannot contain a DAG, a remote target, or references to node outputs. */
export function parseRemoteCliTemplate(yaml: string, identity: { name?: string; version?: string } = {}): RemoteCliTemplateDefinition {
  if (typeof yaml !== 'string' || yaml.length > 1_000_000) throw new Error('Remote CLI template YAML exceeds the 1 MB limit');
  const value = cloneJson(parse(yaml) as JsonValue);
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Remote CLI template must be a mapping');
  for (const key of Object.keys(value)) {
    if (!['type', 'name', 'version', 'description', 'input', 'inputs'].includes(key)) throw new Error(`Remote CLI template: unsupported field ${key}`);
  }
  if (value.type !== 'remote-cli') throw new Error('Remote CLI template requires type: remote-cli');
  assertWorkflowName(value.name, 'Remote CLI template name');
  assertWorkflowName(value.version, 'Remote CLI template version');
  if ((identity.name !== undefined && identity.name !== value.name) || (identity.version !== undefined && identity.version !== value.version)) throw new Error('Remote CLI template identity does not match its YAML');
  if (typeof value.description !== 'string') throw new Error('Remote CLI template description must be a string');
  assertDataSchema(value.input, 'Remote CLI template input');
  if (value.input.type !== 'object') throw new Error('Remote CLI template input must be an object schema');
  const bindings = value.inputs;
  if (!bindings || typeof bindings !== 'object' || Array.isArray(bindings)) throw new Error('Remote CLI template inputs must be a mapping');
  if (!Object.hasOwn(bindings, 'command')) throw new Error('Remote CLI template requires a command mapping');
  for (const [key, binding] of Object.entries(bindings)) {
    if (!['command', 'args', 'extraArgs', 'stdin'].includes(key)) throw new Error(`Remote CLI template inputs: unsupported field ${key}`);
    assertWorkflowBinding(binding, `Remote CLI template inputs.${key}`);
    if ('node' in binding) throw new Error('Remote CLI templates cannot reference workflow nodes');
    if ('input' in binding && value.input.additionalProperties === false && !Object.hasOwn(value.input.properties ?? {}, binding.input)) throw new Error(`Remote CLI template: unknown input ${binding.input}`);
  }
  return value as unknown as RemoteCliTemplateDefinition;
}

export function serializeRemoteCliTemplate(definition: RemoteCliTemplateDefinition): string {
  return stringify(cloneJson(definition as unknown as JsonValue));
}

interface TemplateIndex { entries: Record<string, { yamlRef: string; hash: string }> }

/** A separate namespace with mandatory versions and immutable definitions. */
export class RemoteCliTemplateRegistry {
  constructor(readonly store: WorkflowStore, private readonly key = 'remote-cli-templates/index') {}

  private async index(): Promise<{ revision: number | null; value: TemplateIndex }> {
    const stored = await this.store.read(this.key);
    if (!stored) return { revision: null, value: { entries: {} } };
    const value = cloneJson(stored.value) as unknown as TemplateIndex;
    try {
      if (!Number.isSafeInteger(stored.revision) || stored.revision < 0 || !value || typeof value !== 'object' || Array.isArray(value)
        || Object.keys(value).join(',') !== 'entries' || !value.entries || typeof value.entries !== 'object' || Array.isArray(value.entries)) throw new Error('Invalid index');
      for (const [key, entry] of Object.entries(value.entries)) {
        const parts = key.split('@');
        if (parts.length !== 2) throw new Error('Invalid template key');
        assertWorkflowName(parts[0], 'Template name'); assertWorkflowName(parts[1], 'Template version');
        if (!entry || typeof entry !== 'object' || Array.isArray(entry) || Object.keys(entry).sort().join(',') !== 'hash,yamlRef'
          || typeof entry.hash !== 'string' || !HASH.test(entry.hash) || typeof entry.yamlRef !== 'string' || !HASH.test(entry.yamlRef)) throw new Error('Invalid template entry');
      }
    } catch (error) { throw new Error('Corrupt remote CLI template registry', { cause: error }); }
    return { revision: stored.revision, value };
  }

  async register(yaml: string): Promise<RegisteredRemoteCliTemplate> {
    const definition = parseRemoteCliTemplate(yaml);
    const hash = remoteCliTemplateHash(definition), yamlRef = await this.store.putArtifact(yaml);
    const key = workflowKey(definition.name, definition.version);
    for (let attempt = 0; attempt < 8; attempt++) {
      const index = await this.index();
      const existing = index.value.entries[key];
      if (existing) {
        if (existing.hash !== hash) throw new Error(`Remote CLI template ${key} is immutable; create a new version`);
        return this.resolve(definition.name, definition.version);
      }
      index.value.entries[key] = { hash, yamlRef };
      try {
        await this.store.compareAndSwap(this.key, index.revision, index.value as unknown as JsonValue);
        return this.resolve(definition.name, definition.version);
      } catch (error) { if (!(error instanceof WorkflowConflictError) || attempt === 7) throw error; }
    }
    throw new WorkflowConflictError('Remote CLI template registry update did not converge');
  }

  async resolve(name: string, version: string): Promise<RegisteredRemoteCliTemplate> {
    assertWorkflowName(name, 'Remote CLI template name'); assertWorkflowName(version, 'Remote CLI template version');
    const index = await this.index(), entry = index.value.entries[workflowKey(name, version)];
    if (!entry) throw new Error(`Remote CLI template ${name}@${version} is not registered`);
    const yaml = await this.store.getArtifact(entry.yamlRef);
    if (contentHash(yaml) !== entry.yamlRef) throw new Error(`Remote CLI template ${name} artifact hash mismatch`);
    const definition = parseRemoteCliTemplate(yaml, { name, version });
    if (remoteCliTemplateHash(definition) !== entry.hash) throw new Error(`Remote CLI template ${name} content hash mismatch`);
    return { definition, ...entry };
  }

  async list(): Promise<RegisteredRemoteCliTemplate[]> {
    const index = await this.index();
    return Promise.all(Object.keys(index.value.entries).sort().map((key) => {
      const [name, version] = key.split('@');
      return this.resolve(name!, version!);
    }));
  }
}

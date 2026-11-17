import { assertWorkflowName, definitionHash, parseWorkflowDefinition, workflowKey } from './definitions';
import { WorkflowConflictError, type RegisteredWorkflow, type WorkflowStore, type WorkflowEvaluation } from './planTypes';
import { canonicalJson, cloneJson, contentHash, type JsonValue } from './values';

interface RegistryIndex {
  entries: Record<string, { yamlRef: string; hash: string; derivedFrom?: string }>;
  defaults: Record<string, string>;
}

function assertRegistryKey(value: unknown): asserts value is string {
  if (typeof value !== 'string' || value.split('@').length !== 2) throw new Error('Invalid workflow registry key');
  const [name, version] = value.split('@');
  assertWorkflowName(name, 'Registered workflow name');
  assertWorkflowName(version, 'Registered workflow version');
}

function registryObject(value: unknown): asserts value is Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Expected a registry mapping');
}

function validateRegistryIndex(value: unknown): asserts value is RegistryIndex {
  try {
    registryObject(value);
    if (Object.keys(value).sort().join(',') !== 'defaults,entries') throw new Error('Invalid registry fields');
    registryObject(value.entries);
    registryObject(value.defaults);
    for (const [key, entry] of Object.entries(value.entries)) {
      assertRegistryKey(key);
      registryObject(entry);
      if (Object.keys(entry).some((field) => !['yamlRef', 'hash', 'derivedFrom'].includes(field))
        || typeof entry.yamlRef !== 'string' || !/^sha256:[0-9a-f]{64}$/.test(entry.yamlRef)
        || typeof entry.hash !== 'string' || !/^sha256:[0-9a-f]{64}$/.test(entry.hash)) {
        throw new Error(`Invalid entry ${key}`);
      }
      if (Object.hasOwn(entry, 'derivedFrom')) {
        assertRegistryKey(entry.derivedFrom);
        if (entry.derivedFrom === key || !Object.hasOwn(value.entries, entry.derivedFrom)) {
          throw new Error(`Invalid provenance for ${key}`);
        }
      }
    }
    for (const [name, version] of Object.entries(value.defaults)) {
      assertWorkflowName(name, 'Default workflow name');
      assertWorkflowName(version, 'Default workflow version');
      if (!Object.hasOwn(value.entries, workflowKey(name, version))) throw new Error(`Missing default workflow ${name}@${version}`);
    }
  } catch (error) {
    throw new Error('Corrupt workflow registry', { cause: error });
  }
}

interface Assessment {
  formatVersion: 1;
  registryKey: string;
  name: string;
  candidateVersion: string;
  baselineVersion: string;
  candidateHash: string;
  baselineHash: string;
  caseIds: string[];
  evaluations: { baseline: WorkflowEvaluation; candidate: WorkflowEvaluation }[];
  costRatio: number;
  durationRatio: number;
  passed: boolean;
}

function validateEvaluation(result: WorkflowEvaluation, caseId: string): void {
  if (!result || result.caseId !== caseId || typeof result.passed !== 'boolean'
    || ![result.quality, result.durationMs, result.cost].every((value) => Number.isFinite(value) && value >= 0)
    || !Array.isArray(result.evidence) || !result.evidence.length
    || result.evidence.some((value) => typeof value !== 'string' || !value)) throw new Error(`Invalid evaluation evidence for ${caseId}`);
}

function assessmentPasses(assessment: Assessment): boolean {
  if (!assessment || assessment.formatVersion !== 1 || typeof assessment.registryKey !== 'string'
    || !['name', 'candidateVersion', 'baselineVersion', 'candidateHash', 'baselineHash'].every((key) => typeof (assessment as unknown as Record<string, unknown>)[key] === 'string')
    || typeof assessment.passed !== 'boolean'
    || ![assessment.costRatio, assessment.durationRatio].every((value) => Number.isFinite(value) && value > 0)
    || !Array.isArray(assessment.caseIds) || !assessment.caseIds.length
    || assessment.caseIds.some((id) => typeof id !== 'string' || !id)
    || new Set(assessment.caseIds).size !== assessment.caseIds.length
    || !Array.isArray(assessment.evaluations) || assessment.evaluations.length !== assessment.caseIds.length) throw new Error('Invalid evaluation assessment');
  assessment.evaluations.forEach((pair, index) => {
    if (!pair) throw new Error('Invalid evaluation pair');
    validateEvaluation(pair.baseline, assessment.caseIds[index]!);
    validateEvaluation(pair.candidate, assessment.caseIds[index]!);
  });
  return assessment.evaluations.every((pair) => pair.candidate.passed && pair.candidate.quality >= pair.baseline.quality
    && pair.candidate.cost <= pair.baseline.cost * assessment.costRatio
    && pair.candidate.durationMs <= pair.baseline.durationMs * assessment.durationRatio);
}

/** Definitions are immutable; only the default pointer and evaluation records change. */
export class WorkflowRegistry {
  constructor(readonly store: WorkflowStore, private readonly key = 'registry/index') {}

  /** Evaluation must describe an immutable dependency closure, never moving defaults. */
  private async assertPinnedDependencyClosure(root: RegisteredWorkflow): Promise<void> {
    const resolved = new Map<string, RegisteredWorkflow>();
    let nodes = 0;
    const visit = async (entry: RegisteredWorkflow, ancestors: ReadonlySet<string>, depth: number): Promise<void> => {
      const key = workflowKey(entry.definition.name, entry.definition.version);
      if (ancestors.has(key)) throw new Error(`Evaluation dependency cycle at ${key}`);
      if (depth > 16) throw new Error('Evaluation dependency closure exceeds maximum depth 16');
      const path = new Set(ancestors).add(key);
      for (const node of entry.definition.nodes) {
        if (++nodes > 1000) throw new Error('Evaluation dependency closure exceeds maximum node count 1000');
        if (node.type !== 'sub-workflow') continue;
        const reference = node.subworkflow!;
        if (!reference.version) {
          throw new Error(`Evaluation requires version-pinned sub-workflows: ${key}/${node.name}. Ask the planner to set subworkflow.version on every recursive named dependency before evaluation or promotion.`);
        }
        const childKey = workflowKey(reference.name!, reference.version);
        let child = resolved.get(childKey);
        if (!child) {
          child = await this.resolve(reference.name!, reference.version);
          resolved.set(childKey, child);
        }
        await visit(child, path, depth + 1);
      }
    };
    await visit(root, new Set(), 1);
  }

  private async index(): Promise<{ revision: number | null; value: RegistryIndex }> {
    const stored = await this.store.read(this.key);
    if (!stored) return { revision: null, value: { entries: {}, defaults: {} } };
    if (!Number.isSafeInteger(stored.revision) || stored.revision < 0) throw new Error('Corrupt workflow registry revision');
    // Copy first so adapter-owned objects, inherited fields, and accessors never
    // become registry state or get mutated by a registration attempt.
    const value = cloneJson(stored.value);
    validateRegistryIndex(value);
    return { revision: stored.revision, value };
  }

  async register(yaml: string, options: { name?: string; version?: string; activate?: boolean; derivedFrom?: string } = {}): Promise<RegisteredWorkflow> {
    const definition = parseWorkflowDefinition(yaml, options);
    const hash = definitionHash(definition);
    const yamlRef = await this.store.putArtifact(yaml);
    const key = workflowKey(definition.name, definition.version);
    if (options.derivedFrom !== undefined) {
      assertRegistryKey(options.derivedFrom);
      const index = await this.index();
      if (options.derivedFrom === key) throw new Error('Workflow cannot derive from itself');
      if (!Object.hasOwn(index.value.entries, options.derivedFrom)) throw new Error(`Unknown source workflow ${options.derivedFrom}`);
    }
    for (let attempt = 0; attempt < 8; attempt++) {
      const index = await this.index();
      const existing = index.value.entries[key];
      if (existing && existing.hash !== hash) throw new Error(`Workflow ${key} is immutable; create a new version`);
      if (existing && options.derivedFrom) {
        if (existing.derivedFrom && existing.derivedFrom !== options.derivedFrom) throw new Error('Workflow provenance is immutable');
        existing.derivedFrom = options.derivedFrom;
      }
      if (!existing) index.value.entries[key] = { yamlRef, hash, ...(options.derivedFrom ? { derivedFrom: options.derivedFrom } : {}) };
      if (options.activate) {
        const active = index.value.defaults[definition.name];
        if (active && active !== definition.version) throw new Error('Replacing a default requires an evaluated promotion');
        index.value.defaults[definition.name] = definition.version;
      }
      validateRegistryIndex(index.value);
      try {
        await this.store.compareAndSwap(this.key, index.revision, index.value as unknown as JsonValue);
        return this.resolve(definition.name, definition.version);
      } catch (error) { if (!(error instanceof WorkflowConflictError) || attempt === 7) throw error; }
    }
    throw new WorkflowConflictError('Registry update did not converge');
  }

  async resolve(name: string, version?: string): Promise<RegisteredWorkflow> {
    const index = await this.index();
    const selected = version ?? index.value.defaults[name];
    const entry = selected ? index.value.entries[workflowKey(name, selected)] : undefined;
    if (!entry) throw new Error(`Workflow ${name}@${selected ?? 'default'} is not registered`);
    const definition = parseWorkflowDefinition(await this.store.getArtifact(entry.yamlRef), { name, version: selected });
    if (definitionHash(definition) !== entry.hash) throw new Error(`Workflow ${name} content hash mismatch`);
    return { definition, ...entry };
  }

  async list(): Promise<RegisteredWorkflow[]> {
    const index = await this.index();
    return Promise.all(Object.keys(index.value.entries).sort().map((key) => {
      const split = key.lastIndexOf('@');
      return this.resolve(key.slice(0, split), key.slice(split + 1));
    }));
  }

  async search(query: string, limit = 20): Promise<RegisteredWorkflow[]> {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100) throw new Error('Invalid registry search limit');
    const terms = query.toLocaleLowerCase().split(/\s+/).filter(Boolean);
    const entries = await this.list();
    return entries.map((entry) => {
      const d = entry.definition;
      const text = [d.name, d.description, d.applicability ?? '', ...(d.tags ?? [])].join(' ').toLocaleLowerCase();
      return { entry, score: terms.filter((term) => text.includes(term)).length };
    }).filter(({ score }) => !terms.length || score > 0).sort((a, b) => b.score - a.score).slice(0, limit).map(({ entry }) => entry);
  }

  async evaluate(options: {
    name: string; candidateVersion: string; baselineVersion: string; caseIds: string[];
    evaluate: (workflow: RegisteredWorkflow, caseId: string) => Promise<WorkflowEvaluation>;
    maxCostRatio?: number; maxDurationRatio?: number;
  }): Promise<{ ref: string; passed: boolean }> {
    const { caseIds } = options;
    if (!caseIds.length || new Set(caseIds).size !== caseIds.length || caseIds.some((id) => !id)) throw new Error('Evaluation requires unique, non-empty case IDs');
    const baseline = await this.resolve(options.name, options.baselineVersion);
    const candidate = await this.resolve(options.name, options.candidateVersion);
    if (baseline.hash === candidate.hash) throw new Error('An optimization candidate must differ from its baseline');
    await this.assertPinnedDependencyClosure(baseline);
    await this.assertPinnedDependencyClosure(candidate);
    const costRatio = options.maxCostRatio ?? 1;
    const durationRatio = options.maxDurationRatio ?? 1;
    if (![costRatio, durationRatio].every((value) => Number.isFinite(value) && value > 0)) throw new Error('Invalid evaluation budget');
    const evaluations: { baseline: WorkflowEvaluation; candidate: WorkflowEvaluation }[] = [];
    for (const caseId of caseIds) {
      const pair = { baseline: await options.evaluate(baseline, caseId), candidate: await options.evaluate(candidate, caseId) };
      for (const result of Object.values(pair)) validateEvaluation(result, caseId);
      evaluations.push(cloneJson(pair as unknown as JsonValue) as unknown as typeof pair);
    }
    const assessment: Assessment = { formatVersion: 1, registryKey: this.key, name: options.name,
      candidateVersion: options.candidateVersion, baselineVersion: options.baselineVersion,
      candidateHash: candidate.hash, baselineHash: baseline.hash, caseIds: [...caseIds], evaluations, costRatio, durationRatio, passed: false };
    const passed = assessmentPasses(assessment);
    assessment.passed = passed;
    const ref = await this.store.putArtifact(canonicalJson(assessment as unknown as JsonValue));
    await this.store.compareAndSwap(`evaluations/${ref.slice(7)}`, null, { ref, passed, registryKey: this.key }).catch(async (error) => {
      if (!(error instanceof WorkflowConflictError) || !(await this.store.read(`evaluations/${ref.slice(7)}`))) throw error;
    });
    return { ref, passed };
  }

  async promote(assessmentRef: string): Promise<void> {
    if (!/^sha256:[0-9a-f]{64}$/.test(assessmentRef)) throw new Error('Invalid evaluation reference');
    const registered = await this.store.read(`evaluations/${assessmentRef.slice(7)}`);
    if (!registered) throw new Error('Promotion requires an evaluation produced by this registry');
    const marker = registered.value as { ref?: string; passed?: boolean; registryKey?: string };
    if (marker.ref !== assessmentRef || marker.registryKey !== this.key) throw new Error('Evaluation marker mismatch');
    const assessment = JSON.parse(await this.store.getArtifact(assessmentRef)) as Assessment;
    const passed = assessmentPasses(assessment);
    if (assessment.registryKey !== this.key || assessment.passed !== passed || marker.passed !== passed) throw new Error('Evaluation assessment mismatch');
    if (!passed) throw new Error('Candidate did not pass evaluation');
    const index = await this.index();
    const candidate = index.value.entries[workflowKey(assessment.name, assessment.candidateVersion)];
    const baseline = index.value.entries[workflowKey(assessment.name, assessment.baselineVersion)];
    if (!candidate || !baseline || candidate.hash !== assessment.candidateHash || baseline.hash !== assessment.baselineHash) throw new Error('Evaluation is stale');
    if (index.value.defaults[assessment.name] !== assessment.baselineVersion) throw new WorkflowConflictError('Workflow default changed since evaluation');
    await this.assertPinnedDependencyClosure(await this.resolve(assessment.name, assessment.baselineVersion));
    await this.assertPinnedDependencyClosure(await this.resolve(assessment.name, assessment.candidateVersion));
    index.value.defaults[assessment.name] = assessment.candidateVersion;
    await this.store.compareAndSwap(this.key, index.revision, index.value as unknown as JsonValue);
  }
}

export function capabilityMetadata<Value extends { execute: unknown; reconcile?: unknown }>(capability: Value): Omit<Value, 'execute' | 'reconcile'> {
  const { execute: _execute, reconcile: _reconcile, ...metadata } = capability;
  return cloneJson(metadata as unknown as JsonValue) as unknown as Omit<Value, 'execute' | 'reconcile'>;
}

export function capabilityHash(capability: Parameters<typeof capabilityMetadata>[0]): string {
  return contentHash(canonicalJson(capabilityMetadata(capability) as unknown as JsonValue));
}

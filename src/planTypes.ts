import type { JsonObject, JsonValue, DataSchema } from './values';

/** JSON documents use optimistic revisions; artifacts are immutable text. */
export interface StoredWorkflowDocument {
  revision: number;
  value: JsonValue;
}

export interface WorkflowStore {
  /** Exclusive local ownership; abandoned process locks can be recovered by the adapter. */
  acquireRun(runId: string): Promise<() => void>;
  read(key: string): Promise<StoredWorkflowDocument | null>;
  compareAndSwap(key: string, expectedRevision: number | null, value: JsonValue): Promise<StoredWorkflowDocument>;
  putArtifact(text: string): Promise<string>;
  getArtifact(ref: string): Promise<string>;
}

export class WorkflowConflictError extends Error {
  constructor(message: string) { super(message); this.name = 'WorkflowConflictError'; }
}

export interface WorkflowCapability {
  id: string;
  /** A specialized execution category; omitted capabilities serve code/llm nodes. */
  nodeType?: import('./dagExecutor').NodeType;
  configSchema?: DataSchema;
  /** Reconcile interrupted external effects before another execution. */
  recovery?: 'reconcile';
  reconcile?(input: JsonObject, context: CapabilityExecutionContext): Promise<CapabilityReconciliation>;
  version: string;
  description: string;
  input: DataSchema;
  output: DataSchema;
  /** The caller grants these effects before planning or execution. */
  effects?: string[];
  /** A local named resource, acquired only while this capability executes. */
  resource?: string;
  execute(input: JsonObject, context: CapabilityExecutionContext): Promise<JsonValue>;
}

export type CapabilityReconciliation =
  | { status: 'completed'; output: JsonValue }
  | { status: 'not-started' }
  | { status: 'unknown'; reason?: string };

export interface CapabilityExecutionContext {
  runId: string;
  nodePath: string;
  attempt: number;
  /** Stable across retries: external effects must reconcile using this key. */
  operationId: string;
  signal?: AbortSignal;
  emit(event: JsonObject): void;
}

export type WorkflowBinding =
  | { input: string; path?: string[]; fallback?: JsonValue }
  | { node: string; path?: string[]; fallback?: JsonValue }
  | { value: JsonValue };

export interface WorkflowCondition {
  binding: WorkflowBinding;
  equals: JsonValue;
}

export interface PlannedWorkflowNode {
  name: string;
  brief?: string;
  icon_hint?: 'setup' | 'llm' | 'parse' | 'validate' | 'apply' | 'finalize';
  type: import('./dagExecutor').NodeType;
  config?: JsonObject;
  /** Each iteration consumes the preceding child's output as its input. */
  repeat?: { max_iterations: number; until: WorkflowCondition };
  description?: string;
  depends_on?: string[];
  trigger_rule?: 'all_success' | 'one_success' | 'none_failed_min_one_success' | 'all_done';
  function?: string;
  /** Registered agent capability, defaulting to llm. */
  runner?: string;
  /** A version-pinned command template in the remote-cli namespace. */
  template?: { name: string; version: string };
  tools?: string | string[];
  prompt?: { template: string; instructions?: string; checks?: string };
  produces?: string[];
  subworkflow?: { source: string; name?: string; version?: string };
  inputs?: Record<string, WorkflowBinding>;
  when?: WorkflowCondition;
  retry?: { attempts: number; backoff_ms?: number[] };
  timeout_ms?: number;
}

/** Portable YAML definition. Runtime handles never enter this document. */
export interface WorkflowDefinition {
  name: string;
  version: string;
  description: string;
  tags?: string[];
  applicability?: string;
  input: DataSchema;
  output: DataSchema;
  outputs: Record<string, WorkflowBinding>;
  nodes: PlannedWorkflowNode[];
}

export interface RegisteredWorkflow {
  definition: WorkflowDefinition;
  yamlRef: string;
  hash: string;
  derivedFrom?: string;
}

export type RemoteCliTemplateBinding = Exclude<WorkflowBinding, { node: string }>;

/** Command mappings are portable data; no runtime target or shell is implicit. */
export interface RemoteCliTemplateDefinition {
  type: 'remote-cli';
  name: string;
  version: string;
  description: string;
  input: DataSchema;
  inputs: Record<string, RemoteCliTemplateBinding>;
}

export interface RegisteredRemoteCliTemplate {
  definition: RemoteCliTemplateDefinition;
  yamlRef: string;
  hash: string;
}

export interface LockedWorkflow {
  definition: WorkflowDefinition;
  yamlRef: string;
  hash: string;
  /** Exact child selected at compilation; execution never follows registry defaults. */
  children: Record<string, string>;
  /** Complete immutable command templates selected for this definition's nodes. */
  remoteCliTemplates?: Record<string, RegisteredRemoteCliTemplate>;
}

export interface LockedCapability {
  id: string;
  version: string;
  hash: string;
}

export interface WorkflowPlan {
  formatVersion: 1;
  root: string;
  workflows: Record<string, LockedWorkflow>;
  capabilities: Record<string, LockedCapability>;
  /** The grant and required operations are immutable parts of this plan. */
  policy: WorkflowPlanPolicy;
  hash: string;
}

export interface WorkflowPlanPolicy {
  allowedEffects: string[];
  requiredCapabilities?: string[];
  maxNodes?: number;
  maxDepth?: number;
  maxRetries?: number;
}

export interface WorkflowPlannerRequest {
  task: string;
  input: JsonObject;
  constraints: string[];
  /** Caller-owned grants and required operations; proposals cannot change them. */
  policy: WorkflowPlanPolicy;
  capabilities: Omit<WorkflowCapability, 'execute' | 'reconcile'>[];
  workflows: RegisteredWorkflow[];
  remoteCliTemplates?: RegisteredRemoteCliTemplate[];
  diagnostics: string[];
  previousYaml?: string;
  signal?: AbortSignal;
}

export interface WorkflowPlanner {
  plan(request: WorkflowPlannerRequest): Promise<{ yaml: string; rationale: string }>;
}

export interface WorkflowRunEvent {
  sequence: number;
  type: string;
  nodePath?: string;
  at: number;
  data?: JsonObject;
}

export interface WorkflowNodeRecord {
  status: 'running' | 'uncertain' | 'completed' | 'skipped' | 'failed';
  attempt: number;
  inputHash: string;
  output?: JsonValue;
  startedAt?: number;
  completedAt?: number;
  error?: string;
}

export interface WorkflowRunRecord {
  formatVersion: 1;
  id: string;
  plan: WorkflowPlan;
  input: JsonObject;
  status: 'running' | 'succeeded' | 'failed' | 'cancelled';
  nodes: Record<string, WorkflowNodeRecord>;
  events: WorkflowRunEvent[];
  output?: JsonObject;
  error?: string;
  createdAt: number;
  updatedAt: number;
}

export interface WorkflowEvaluation {
  caseId: string;
  passed: boolean;
  quality: number;
  durationMs: number;
  cost: number;
  evidence: string[];
}

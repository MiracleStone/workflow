/**
 * RN-compatible DAG workflow engine. Ideas borrowed from Archon's
 * `@archon/workflows/dag-executor`, reimplemented as a pure-TS module with
 * no Node.js dependencies so it ships inside the Expo host on iOS / Android
 * / Web.
 *
 * Concepts adopted from Archon:
 *   - Declarative nodes with `depends_on` → topological execution
 *   - `loop { until, max_iterations }` for retry-until-condition patterns
 *   - `retry { attempts, backoffMs }` for transient-failure retries
 *   - Per-node `when` predicate for conditional skipping
 *   - Streaming `WorkflowEvent` emitter for live UI dashboards
 *
 * A node's executor is bound from its declared `type`:
 *   - `llm`          → the built-in LLM runner (reads `node.spec`)
 *   - `code`         → a registered deterministic function
 *   - `sub-workflow` → an expansion placeholder (spliced at runtime)
 * The bound function is stored in `handler`; it is never named in YAML.
 *
 * Handlers return the new context; the executor stitches outputs through
 * the graph. A handler can also throw to fail its node, which triggers the
 * configured retry / loop policy.
 */

export type WorkflowContext = Record<string, unknown>;

/** Declarative prompt metadata carried by an LLM node. Consumers decide how to render it. */
export interface WorkflowPromptSpec {
  template: string;
  instructions?: string;
  checks?: string;
  context_files?: string[];
  produces?: string[];
}

function createAbortError(message = 'Aborted'): Error {
  const error = new Error(message);
  error.name = 'AbortError';
  return error;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw createAbortError();
}

export interface NodeEmitter<TEvent> {
  /** Emit a domain-level event (e.g. Nomi's GenerationEvent) for the UI. */
  emit(event: TEvent): void;
}

export interface NodeHandlerInput<Context extends WorkflowContext, TEvent> {
  ctx: Context;
  /** The node currently executing — lets a bound executor read `node.spec`,
   *  `node.toolSet`, `node.produces`, etc. without closing over them. */
  node: WorkflowNode<Context, TEvent>;
  /** Current 1-based attempt counter for retry-enabled nodes. */
  attempt: number;
  /** Current 1-based iteration for loop-enabled nodes. */
  iteration: number;
  /** Shared abort signal (user pressed cancel / screen unmounted). */
  signal?: AbortSignal;
  /** Domain event emitter pipe-through for UI. */
  emit: NodeEmitter<TEvent>['emit'];
}

export type NodeHandler<Context extends WorkflowContext, TEvent> = (
  input: NodeHandlerInput<Context, TEvent>,
) => Promise<Partial<Context>>;

export interface LoopConfig<Context extends WorkflowContext> {
  /** Stop the loop when this returns true. Called AFTER each successful iteration. */
  until: (ctx: Context) => boolean;
  /** Optional hard cap. When omitted, continue until `until` succeeds or the run is aborted. */
  max_iterations?: number;
  /** Override the default linear-backoff between iterations. */
  backoffMs?: (iteration: number) => number;
}

export interface RetryConfig {
  /** How many additional attempts after the first one fails. */
  attempts: number;
  /** Backoff override. Default: exponential starting at 500ms, cap 30s. */
  backoffMs?: (attempt: number) => number;
}

export type TriggerRule =
  /** (Default) Every parent must have completed successfully. */
  | 'all_success'
  /** At least one parent must have completed successfully; others may have failed or skipped. */
  | 'one_success'
  /** No parent errored AND at least one parent completed successfully. */
  | 'none_failed_min_one_success'
  /** All parents must have reached any terminal status (completed / skipped / error). */
  | 'all_done';

/** Declarative node `type` — decides how the node runs (independent of `kind`). */
export type NodeType = 'agent' | 'llm' | 'code' | 'sub-workflow' | 'remote-cli' | `${string}.${string}`;

/** Consumer-owned sub-workflow source and optional immutable version. */
export interface SubworkflowRef {
  source: string;
  name?: string;
  version?: string;
}

export interface WorkflowNode<Context extends WorkflowContext, TEvent> {
  id: string;
  /** Human-readable label; surfaced in events for dashboards. */
  label: string;
  /** Free-form category used by dashboards to pick an icon. */
  kind: 'setup' | 'llm' | 'parse' | 'validate' | 'apply' | 'finalize';
  /** Node ids that must complete before this runs. */
  depends_on?: string[];
  /**
   * Policy for deciding whether this node should actually execute once all
   * its parents have reached terminal status. Default `all_success` — matches
   * the sequential-fail-fast behavior of the pre-concurrent executor.
   */
  trigger_rule?: TriggerRule;
  /** Optional predicate — if returns false, the node is skipped. */
  when?: (ctx: Context) => boolean;
  /** If set, the node body runs in a loop until `until(ctx)` returns true. */
  loop?: LoopConfig<Context>;
  /** If set, failures trigger this many extra attempts before bubbling. */
  retry?: RetryConfig;
  /** UI hint — dashboards render the attempt counter as "N/M". */
  maxAttempts?: number;
  /** Description for the UI. */
  description?: string;
  /** The bound executor (derived from `type`/`function` by the loader). */
  handler: NodeHandler<Context, TEvent>;

  /* ── Spec-driven fields (set by the workflow loader; read by bound handlers) ── */

  /** Execution category the loader bound the handler from. */
  type?: NodeType;
  /** Registered code-op name (for `type: code`) — informational. */
  fn?: string;
  /** Declarative prompt spec (for `type: llm`) — consumed by the LLM runner. */
  spec?: WorkflowPromptSpec;
  /** Named tool set or explicit tool list (for `type: llm`). */
  toolSet?: string | string[];
  /** Output files (for `type: llm`) — drives `done()` validation + workspace registration. */
  produces?: string[];
  /** Raw `loop.until_context_key` — the LLM runner writes the gate verdict here. */
  untilContextKey?: string;
  /** Sub-workflow expansion descriptor (for `type: sub-workflow`). */
  subworkflow?: SubworkflowRef;
}

export interface Workflow<Context extends WorkflowContext, TEvent> {
  id: string;
  /** Stable definition/release identity. Defaults to id; never use a per-expansion nonce. */
  definitionIdentity?: string;
  nodes: WorkflowNode<Context, TEvent>[];
  /** Fires once before each handler attempt (including every loop iteration). */
  onNodeStart?: (node: WorkflowNode<Context, TEvent>, attempt: number, iteration: number) => void;
  /** Optional — fires when a node finishes (either success or final failure). */
  onNodeEnd?: (
    node: WorkflowNode<Context, TEvent>,
    status: 'completed' | 'skipped' | 'error',
    err?: Error,
  ) => void;
}

export type NodeStatus = 'pending' | 'running' | 'completed' | 'skipped' | 'error';

export interface WorkflowCheckpoint<Context extends WorkflowContext> {
  /** Shallow context snapshot; nested service objects remain caller-owned. */
  ctx: Context;
  completedNodeIds: string[];
  /** All known runtime nodes, including running siblings and resolved children. */
  nodeStatuses: Record<string, NodeStatus>;
  /** Sub-workflow entry guards already passed. No implicit UI nodes are added. */
  expandedNodeIds: string[];
}

export interface ExecuteOptions<Context extends WorkflowContext, TEvent> {
  workflow: Workflow<Context, TEvent>;
  initialCtx: Context;
  emit: NodeEmitter<TEvent>['emit'];
  signal?: AbortSignal;
  /**
   * Resolve a `type: sub-workflow` node into a subgraph to splice into the live
   * graph. Returning a workflow splices its nodes (namespaced under the
   * placeholder's name); returning `null` collapses the placeholder to a no-op.
   * Kept as a caller-provided callback so the executor stays generic — the
   * caller owns *how* a sub-workflow is loaded (FileStore, DS selection, etc.).
   */
  resolveSubworkflow?: (
    node: WorkflowNode<Context, TEvent>,
    ctx: Context,
  ) => Promise<Workflow<Context, TEvent> | null>;
  /** Nodes already completed by a previous interrupted run. */
  initialCompletedNodeIds?: Iterable<string>;
  /**
   * Restore terminal states verbatim; pending/running nodes are scheduled again.
   * Explicit states take precedence over initialCompletedNodeIds. To retry an
   * errored node, supply pending. The caller must restore matching context and
   * workflow/resolver versions; this executor does not version definitions.
   */
  initialNodeStatuses?: Readonly<Record<string, NodeStatus>>;
  /** Restore entry decisions, resolving their subgraphs from the same version. */
  initialExpandedNodeIds?: Iterable<string>;
  /** Maximum active handlers/resolvers. Positive integer; default 4. */
  maxConcurrency?: number;
  /**
   * Concurrent writes to a context key default to an error if their values
   * differ. A node started after the previous writer commits may overwrite it.
   * Explicit last-completion-wins accepts order-dependent concurrent updates.
   * Nested mutable objects are not isolated by either policy.
   */
  contextConflictPolicy?: 'error' | 'last-completion-wins';
  /**
   * Serialized after each terminal node or successful subgraph expansion,
   * before its dependents can start. Failure stops new scheduling and drains
   * already-started work; it cannot undo handler side effects. Checkpoints after
   * the first persistence failure are not attempted.
   */
  onCheckpoint?: (checkpoint: WorkflowCheckpoint<Context>) => void | Promise<void>;
}

/* -------------------------------------------------------------------------- */
/* Topological sort                                                           */
/* -------------------------------------------------------------------------- */

function topoSort<Context extends WorkflowContext, TEvent>(
  nodes: WorkflowNode<Context, TEvent>[],
): WorkflowNode<Context, TEvent>[] {
  const byId = new Map(nodes.map((n) => [n.id, n]));
  if (byId.size !== nodes.length) throw new Error('workflow has duplicate node ids');
  const indeg = new Map<string, number>(nodes.map((n) => [n.id, 0]));
  const children = new Map<string, string[]>(nodes.map((n) => [n.id, []]));

  for (const n of nodes) {
    for (const dep of n.depends_on ?? []) {
      if (!byId.has(dep)) {
        throw new Error(`workflow node "${n.id}" depends on unknown node "${dep}"`);
      }
      indeg.set(n.id, (indeg.get(n.id) ?? 0) + 1);
      children.get(dep)!.push(n.id);
    }
  }

  const out: WorkflowNode<Context, TEvent>[] = [];
  const ready: string[] = [];
  for (const [id, d] of indeg) if (d === 0) ready.push(id);
  // Stable order: use author-declared order among ready nodes
  ready.sort((a, b) => nodes.findIndex((x) => x.id === a) - nodes.findIndex((x) => x.id === b));

  while (ready.length > 0) {
    const id = ready.shift()!;
    out.push(byId.get(id)!);
    for (const c of children.get(id) ?? []) {
      const d = (indeg.get(c) ?? 0) - 1;
      indeg.set(c, d);
      if (d === 0) ready.push(c);
    }
  }

  if (out.length !== nodes.length) {
    throw new Error('workflow has a dependency cycle');
  }
  return out;
}

/* -------------------------------------------------------------------------- */
/* Executor                                                                   */
/* -------------------------------------------------------------------------- */

function defaultRetryBackoff(attempt: number): number {
  return Math.min(30_000, 500 * 2 ** (attempt - 1));
}

function defaultLoopBackoff(_iteration: number): number {
  return 0;
}

async function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  // Even a zero backoff yields to user cancellation in an uncapped loop.
  await new Promise<void>((resolve, reject) => {
    const cleanup = () => signal?.removeEventListener('abort', onAbort);
    const onAbort = () => {
      clearTimeout(timer);
      cleanup();
      reject(createAbortError());
    };
    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, Math.max(0, ms));
    signal?.addEventListener('abort', onAbort, { once: true });
    // Also covers an abort during listener registration by a custom signal.
    if (signal?.aborted) onAbort();
  });
}

function isTerminal(status: NodeStatus | undefined): status is 'completed' | 'skipped' | 'error' {
  return status === 'completed' || status === 'skipped' || status === 'error';
}

function asError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}

/**
 * Run ready nodes as capacity becomes available. Each terminal result is merged
 * and checkpointed serially before releasing dependents; unrelated slow nodes
 * do not form a layer barrier. Handlers receive separate shallow snapshots.
 *
 * Node failures still allow all_done/one_success branches to run. The workflow
 * ultimately rejects if any node failed. Abort or checkpoint failure stops new
 * work and waits for already-started work to settle; handlers must cooperate
 * with AbortSignal for prompt cancellation. External effects are not rolled back.
 */
export async function executeWorkflow<Context extends WorkflowContext, TEvent>(
  opts: ExecuteOptions<Context, TEvent>,
): Promise<Context> {
  topoSort(opts.workflow.nodes);
  const maxConcurrency = opts.maxConcurrency ?? 4;
  if (!Number.isSafeInteger(maxConcurrency) || maxConcurrency < 1) {
    throw new Error('maxConcurrency must be a positive integer');
  }
  if (opts.contextConflictPolicy !== undefined
    && opts.contextConflictPolicy !== 'error'
    && opts.contextConflictPolicy !== 'last-completion-wins') {
    throw new Error('unknown contextConflictPolicy');
  }
  throwIfAborted(opts.signal);

  // The declaration is reusable: only these run-local node copies are spliced.
  const nodes = new Map(opts.workflow.nodes.map((node) => [
    node.id, { ...node, depends_on: node.depends_on?.slice() },
  ]));
  const restored = new Map<string, NodeStatus>();
  for (const id of opts.initialCompletedNodeIds ?? []) restored.set(id, 'completed');
  for (const [id, status] of Object.entries(opts.initialNodeStatuses ?? {})) {
    if (!['pending', 'running', 'completed', 'skipped', 'error'].includes(status)) {
      throw new Error(`invalid restored status for workflow node "${id}"`);
    }
    restored.set(id, status);
  }
  // Retain restored child states even when a completed parent need not expand.
  const statuses = new Map<string, NodeStatus>([...restored].map(([id, status]) => [
    id, status === 'running' ? 'pending' : status,
  ]));
  const errors = new Map<string, unknown>();
  for (const [id, status] of statuses) {
    if (status === 'error') errors.set(id, new Error(`restored workflow node "${id}" is in error state`));
  }
  const initialize = (node: WorkflowNode<Context, TEvent>): void => {
    const status = statuses.get(node.id) ?? 'pending';
    statuses.set(node.id, status);
    if (isTerminal(status)) {
      const error = status === 'error' ? asError(errors.get(node.id)) : undefined;
      if (status !== 'skipped') opts.workflow.onNodeStart?.(node, 1, 1);
      opts.workflow.onNodeEnd?.(node, status, error);
    }
  };
  for (const node of nodes.values()) initialize(node);

  const expanded = new Set(opts.initialExpandedNodeIds ?? []);
  const sentinels = new Set<string>();
  const rootDefinition = opts.workflow.definitionIdentity ?? opts.workflow.id;
  const ancestors = new Map([...nodes.keys()].map((id) => [id, [rootDefinition]]));
  let ctx = { ...opts.initialCtx };
  const keyVersions = new Map<string, number>();
  let revision = 0;
  let fatal: { error: unknown } | undefined;
  let checkpointFailed = false;

  type Result = {
    node: WorkflowNode<Context, TEvent>;
    status: 'completed' | 'skipped' | 'error' | 'expanded';
    versions: Map<string, number>;
    update?: Partial<Context>;
    sub?: Workflow<Context, TEvent> | null;
    error?: unknown;
  };
  const active = new Map<string, Promise<Result>>();
  const settled: Result[] = [];
  let wakeUp: (() => void) | undefined;
  const launch = (node: WorkflowNode<Context, TEvent>): void => {
    statuses.set(node.id, 'running');
    const snapshot = { ...ctx };
    const versions = new Map(keyVersions);
    const task = async (): Promise<Result> => {
      try {
        throwIfAborted(opts.signal);
        // A restored expansion has already passed its entry guard. Its resolver
        // must reconstruct the same version, not make a new routing decision.
        if (!(node.type === 'sub-workflow' && expanded.has(node.id))) {
          if (!triggerRuleSatisfied(node, statuses) || (node.when && !node.when(snapshot))) {
            return { node, versions, status: 'skipped' };
          }
        }
        throwIfAborted(opts.signal);
        if (node.type === 'sub-workflow') {
          opts.workflow.onNodeStart?.(node, 1, 1);
          throwIfAborted(opts.signal);
          const sub = opts.resolveSubworkflow ? await opts.resolveSubworkflow(node, snapshot) : null;
          throwIfAborted(opts.signal);
          if (sub && (ancestors.get(node.id) ?? []).includes(sub.definitionIdentity ?? sub.id)) {
            throw new Error(`recursive sub-workflow definition at "${node.id}": ${[...(ancestors.get(node.id) ?? []), sub.definitionIdentity ?? sub.id].join(' -> ')}`);
          }
          return { node, versions, status: 'expanded', sub };
        }
        const update = sentinels.has(node.id)
          ? {} as Partial<Context>
          : await runNodeWithPolicy(node, snapshot, opts);
        throwIfAborted(opts.signal);
        return { node, versions, status: 'completed', update };
      } catch (error) {
        return { node, versions, status: 'error', error };
      }
    };
    active.set(node.id, task().then((result) => {
      settled.push(result);
      wakeUp?.();
      wakeUp = undefined;
      return result;
    }));
  };

  const checkpoint = async (): Promise<void> => {
    if (checkpointFailed || !opts.onCheckpoint) return;
    try {
      await opts.onCheckpoint({
        ctx: { ...ctx },
        completedNodeIds: [...statuses].filter(([, status]) => status === 'completed').map(([id]) => id),
        nodeStatuses: Object.fromEntries(statuses),
        expandedNodeIds: [...expanded],
      });
    } catch (error) {
      checkpointFailed = true;
      fatal ??= { error };
    }
  };

  while (true) {
    if (opts.signal?.aborted) fatal ??= { error: createAbortError() };
    if (!fatal) {
      for (const node of nodes.values()) {
        if (active.size >= maxConcurrency || opts.signal?.aborted) break;
        if (statuses.get(node.id) !== 'pending') continue;
        if (!(node.depends_on ?? []).every((id) => isTerminal(statuses.get(id)))) continue;
        launch(node);
      }
    }
    if (active.size === 0) break;

    // Settlement is handled in one place, so asynchronous persistence callbacks
    // never overlap and dependencies cannot observe an uncheckpointed result.
    if (settled.length === 0) await new Promise<void>((resolve) => { wakeUp = resolve; });
    const result = settled.shift()!;
    active.delete(result.node.id);
    const { node } = result;
    if (opts.signal?.aborted) fatal ??= { error: createAbortError() };
    try {
      if (result.status === 'expanded') {
        let children: WorkflowNode<Context, TEvent>[] | undefined;
        try {
          children = spliceSubworkflow(node, result.sub ?? null, nodes);
        } catch (error) {
          result.status = 'error';
          result.error = error;
        }
        if (children) {
          expanded.add(node.id);
          sentinels.add(node.id);
          statuses.set(node.id, 'pending');
          const childAncestors = [...(ancestors.get(node.id) ?? []),
            ...(result.sub ? [result.sub.definitionIdentity ?? result.sub.id] : [])];
          for (const child of children) {
            ancestors.set(child.id, childAncestors);
            initialize(child);
          }
        }
      }
      if (result.status === 'completed') {
        const update: Partial<Context> = result.update ?? {};
        const keys = Object.keys(update);
        const conflict = opts.contextConflictPolicy === 'last-completion-wins'
          ? undefined
          : keys.find((key) => keyVersions.get(key) !== result.versions.get(key)
            && !Object.is(ctx[key], update[key]));
        if (conflict !== undefined) {
          result.status = 'error';
          result.error = new Error(`workflow node "${node.id}" has a concurrent context write conflict on "${conflict}"`);
        } else {
          ctx = { ...ctx, ...update };
          for (const key of keys) keyVersions.set(key, ++revision);
        }
      }
      if (result.status !== 'expanded') {
        statuses.set(node.id, result.status);
        if (result.status === 'error') errors.set(node.id, result.error);
        opts.workflow.onNodeEnd?.(
          node,
          result.status,
          result.status === 'error' ? asError(result.error) : undefined,
        );
      }
      await checkpoint();
    } catch (error) {
      // Observer failures are infrastructure failures, not retryable handlers.
      fatal ??= { error };
    }
  }

  if (opts.signal?.aborted) fatal ??= { error: createAbortError() };
  if (fatal) throw fatal.error;
  if (errors.size > 0) throw asError(errors.values().next().value);
  if ([...nodes.keys()].some((id) => statuses.get(id) === 'pending')) {
    throw new Error('workflow stalled with pending nodes');
  }
  return ctx;
}

/**
 * Entry conditions have already passed. Subgraph roots start at that logical
 * entry, not at the original upstream nodes (which may have failed under an
 * all_done entry). The original id becomes an all_success exit sentinel. The
 * expansion is validated completely before changing the run-local graph.
 */
function spliceSubworkflow<Context extends WorkflowContext, TEvent>(
  placeholder: WorkflowNode<Context, TEvent>,
  sub: Workflow<Context, TEvent> | null,
  nodes: Map<string, WorkflowNode<Context, TEvent>>,
): WorkflowNode<Context, TEvent>[] {
  const prefix = `${placeholder.id}/`;
  const children = (sub?.nodes ?? []).map((child) => ({
    ...child,
    id: prefix + child.id,
    depends_on: (child.depends_on ?? []).map((id) => prefix + id),
  }));
  const childIds = new Set(children.map((child) => child.id));
  if (childIds.size !== children.length) throw new Error('sub-workflow has duplicate node ids');
  for (const child of children) {
    if (nodes.has(child.id)) throw new Error(`sub-workflow splice collision: "${child.id}" already exists`);
    for (const dep of child.depends_on) {
      if (!childIds.has(dep)) {
        throw new Error(`sub-workflow node "${child.id}" depends on "${dep}" which is not a sibling in the sub-workflow`);
      }
    }
  }
  const dependedOn = new Set(children.flatMap((child) => child.depends_on));
  const sentinel: WorkflowNode<Context, TEvent> = {
    ...placeholder,
    depends_on: [...childIds].filter((id) => !dependedOn.has(id)),
    handler: async () => ({}),
    type: undefined,
    trigger_rule: 'all_success',
    when: undefined,
    loop: undefined,
    retry: undefined,
  };
  const candidate = new Map(nodes);
  candidate.set(placeholder.id, sentinel);
  for (const child of children) candidate.set(child.id, child);
  topoSort([...candidate.values()]);
  nodes.set(placeholder.id, sentinel);
  for (const child of children) nodes.set(child.id, child);
  return children;
}
function triggerRuleSatisfied<Context extends WorkflowContext, TEvent>(
  node: WorkflowNode<Context, TEvent>,
  statuses: Map<string, NodeStatus>,
): boolean {
  const parents = node.depends_on ?? [];
  if (parents.length === 0) return true;
  const rule: TriggerRule = node.trigger_rule ?? 'all_success';
  const parentStatuses = parents.map((p) => statuses.get(p));

  switch (rule) {
    case 'all_success':
      return parentStatuses.every((s) => s === 'completed');
    case 'one_success':
      return parentStatuses.some((s) => s === 'completed');
    case 'none_failed_min_one_success':
      return (
        !parentStatuses.some((s) => s === 'error') &&
        parentStatuses.some((s) => s === 'completed')
      );
    case 'all_done':
      return parentStatuses.every(
        (s) => s === 'completed' || s === 'skipped' || s === 'error',
      );
  }
}

async function runNodeWithPolicy<Context extends WorkflowContext, TEvent>(
  node: WorkflowNode<Context, TEvent>,
  ctx: Context,
  opts: ExecuteOptions<Context, TEvent>,
): Promise<Partial<Context>> {
  // Case 1: loop — iterate until the predicate, cancellation, or an explicit cap.
  if (node.loop) {
    const { until, max_iterations, backoffMs = defaultLoopBackoff } = node.loop;
    let lastUpdate: Partial<Context> = {};
    let combined = ctx;
    for (let iter = 1; max_iterations === undefined || iter <= max_iterations; iter++) {
      lastUpdate = await runWithRetry(node, combined, opts, iter);
      combined = { ...combined, ...lastUpdate };
      if (until(combined)) {
        return diff(ctx, combined);
      }
      if (max_iterations === undefined || iter < max_iterations) {
        await sleep(backoffMs(iter), opts.signal);
      }
    }
    throw new Error(
      `loop node "${node.id}" exceeded ${max_iterations} iterations without satisfying 'until'`,
    );
  }

  // Case 2: plain node with optional retry
  return runWithRetry(node, ctx, opts, 1);
}

async function runWithRetry<Context extends WorkflowContext, TEvent>(
  node: WorkflowNode<Context, TEvent>,
  ctx: Context,
  opts: ExecuteOptions<Context, TEvent>,
  iteration: number,
): Promise<Partial<Context>> {
  const retryCfg = node.retry;
  const maxAttempts = 1 + (retryCfg?.attempts ?? 0);
  const backoff = retryCfg?.backoffMs ?? defaultRetryBackoff;

  let lastErr: unknown;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    throwIfAborted(opts.signal);
    opts.workflow.onNodeStart?.(node, attempt, iteration);
    throwIfAborted(opts.signal);
    try {
      const update = await node.handler({
        ctx: { ...ctx },
        node,
        attempt,
        iteration,
        signal: opts.signal,
        emit: opts.emit,
      });
      throwIfAborted(opts.signal);
      return update;
    } catch (e) {
      throwIfAborted(opts.signal);
      if (e instanceof Error && e.name === 'AbortError') throw e;
      lastErr = e;
      if (attempt >= maxAttempts) break;
      await sleep(backoff(attempt), opts.signal);
    }
  }
  throw lastErr;
}

function diff<Context extends WorkflowContext>(before: Context, after: Context): Partial<Context> {
  const out: Record<string, unknown> = {};
  for (const k of Object.keys(after)) {
    if ((before as Record<string, unknown>)[k] !== (after as Record<string, unknown>)[k]) {
      out[k] = (after as Record<string, unknown>)[k];
    }
  }
  return out as Partial<Context>;
}

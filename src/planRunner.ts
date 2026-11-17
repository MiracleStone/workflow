import { executeWorkflow, type WorkflowNode } from './dagExecutor';
import { resolveBinding, resolveBindings } from './definitions';
import { verifyWorkflowPlan } from './planning';
import { capabilityMetadata } from './registry';
import type {
  PlannedWorkflowNode, WorkflowCapability, WorkflowNodeRecord, WorkflowPlan,
  WorkflowRunEvent, WorkflowRunRecord, WorkflowStore,
} from './planTypes';
import { canonicalJson, cloneJson, contentHash, validateData, type DataSchema, type JsonObject, type JsonValue } from './values';

export interface ExecuteWorkflowPlanOptions {
  plan: WorkflowPlan;
  capabilities: WorkflowCapability[];
  store: WorkflowStore;
  runId: string;
  input: JsonObject;
  signal?: AbortSignal;
  /** Trusted execution policy; source and approval remain bound to the original plan. */
  ignoreExecutionTimeouts?: true;
  /** Shared across the entire nested tree; only leaf capabilities consume slots. */
  maxConcurrency?: number;
  /** Named local resources default to one slot when not explicitly configured. */
  resources?: Record<string, number>;
  /** Observes committed events. Observer exceptions never change execution. */
  onEvent?: (event: WorkflowRunEvent) => void;
  resume?: boolean;
}

export class WorkflowRunError extends Error {
  constructor(readonly runId: string, cause: unknown) {
    super(`Workflow run "${runId}" failed: ${message(cause)}`, { cause });
    this.name = 'WorkflowRunError';
  }
}

function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function json<T>(value: T): JsonValue { return value as unknown as JsonValue; }
function copy<T>(value: T): T { return cloneJson(json(value)) as unknown as T; }
function hash(value: JsonValue): string { return contentHash(canonicalJson(value)); }

function aborted(signal: AbortSignal): Error {
  if (signal.reason instanceof Error) return signal.reason;
  const error = new Error('Aborted');
  error.name = 'AbortError';
  return error;
}

function assertData(value: unknown, schema: DataSchema, label: string): void {
  const errors = validateData(value, schema, label);
  if (errors.length) throw new Error(errors.join('\n'));
}

/** FIFO local semaphore. A cancelled waiter never consumes capacity. */
class Semaphore {
  private available: number;
  private readonly waiting: { grant: () => void }[] = [];
  constructor(capacity: number) { this.available = capacity; }

  acquire(signal: AbortSignal): Promise<() => void> {
    if (signal.aborted) return Promise.reject(aborted(signal));
    return new Promise((resolve, reject) => {
      let released = false;
      const release = () => {
        if (released) return;
        released = true;
        const next = this.waiting.shift();
        if (next) next.grant();
        else this.available++;
      };
      const waiter = { grant: () => {
        signal.removeEventListener('abort', cancel);
        resolve(release);
      } };
      const cancel = () => {
        const index = this.waiting.indexOf(waiter);
        if (index >= 0) this.waiting.splice(index, 1);
        signal.removeEventListener('abort', cancel);
        reject(aborted(signal));
      };
      if (this.available > 0) { this.available--; waiter.grant(); }
      else {
        this.waiting.push(waiter);
        signal.addEventListener('abort', cancel, { once: true });
        if (signal.aborted) cancel();
      }
    });
  }
}

async function delay(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) throw aborted(signal);
  if (ms <= 0) return;
  await new Promise<void>((resolve, reject) => {
    const cleanup = () => signal.removeEventListener('abort', cancel);
    const cancel = () => { clearTimeout(timer); cleanup(); reject(aborted(signal)); };
    const timer = setTimeout(() => { cleanup(); resolve(); }, ms);
    signal.addEventListener('abort', cancel, { once: true });
    if (signal.aborted) cancel();
  });
}

function validateStoredRun(value: JsonValue, runId: string, plan: WorkflowPlan, input: JsonObject): WorkflowRunRecord {
  const run = copy(value) as unknown as WorkflowRunRecord;
  if (!run || run.formatVersion !== 1 || run.id !== runId || !run.plan || !run.nodes
    || Array.isArray(run.nodes) || !Array.isArray(run.events)
    || !['running', 'succeeded', 'failed', 'cancelled'].includes(run.status)) {
    throw new Error('Stored workflow run is corrupt');
  }
  if (canonicalJson(json(run.plan)) !== canonicalJson(json(plan))) throw new Error('Cannot resume with a different workflow plan');
  if (canonicalJson(run.input) !== canonicalJson(input)) throw new Error('Cannot resume with different workflow input');
  for (const [path, node] of Object.entries(run.nodes)) {
    if (!node || !['running', 'uncertain', 'completed', 'skipped', 'failed'].includes(node.status)
      || !Number.isSafeInteger(node.attempt) || node.attempt < 0 || typeof node.inputHash !== 'string') {
      throw new Error(`Stored node ${path} is corrupt`);
    }
  }
  if (run.events.some((event, index) => !event || event.sequence !== index + 1
    || typeof event.type !== 'string' || typeof event.at !== 'number')) throw new Error('Stored workflow events are corrupt');
  return run;
}

/**
 * Execute an immutable, verified plan under one store-owned run lock. Capabilities
 * may execute at least once: the stable operationId is the external service's
 * reconciliation key, not an exactly-once guarantee. Timeout/cancellation signal
 * the actual handler and wait for it to exit before releasing locks/resources.
 */
export async function executeWorkflowPlan(options: ExecuteWorkflowPlanOptions): Promise<WorkflowRunRecord> {
  const { store, runId } = options;
  let releaseRun: (() => void) | undefined;
  let record: WorkflowRunRecord | undefined;
  let revision: number | null = null;
  const runKey = `runs/${runId}`;
  const controller = new AbortController();
  const cancel = () => controller.abort(options.signal?.reason);
  options.signal?.addEventListener('abort', cancel, { once: true });
  if (options.signal?.aborted) cancel();
  let queue: Promise<void> = Promise.resolve();
  let persistenceFailure: { error: unknown } | undefined;

  const notify = (event: WorkflowRunEvent): void => {
    try {
      void Promise.resolve(options.onEvent?.(copy(event))).catch(() => {});
    } catch { /* Committed observers do not own execution. */ }
  };
  const persist = (mutate: (next: WorkflowRunRecord) => void, event?: Omit<WorkflowRunEvent, 'sequence' | 'at'>): Promise<void> => {
    const safeEvent = event ? copy(event) : undefined;
    const operation = queue.then(async () => {
      if (persistenceFailure) throw persistenceFailure.error;
      const next = copy(record!);
      mutate(next);
      next.updatedAt = Date.now();
      const committed = safeEvent ? { ...safeEvent, sequence: next.events.length + 1, at: next.updatedAt } : undefined;
      if (committed) next.events.push(committed);
      const stored = await store.compareAndSwap(runKey, revision, json(next));
      revision = stored.revision;
      record = next;
      if (committed) notify(committed);
    });
    queue = operation.catch((error) => {
      persistenceFailure ??= { error };
      controller.abort(error);
      throw error;
    });
    // emit() has a void contract; its rejected writes still poison the queue,
    // but must not create an unhandled rejection before the runner can flush it.
    void queue.catch(() => {});
    return operation;
  };
  const check = (signal: AbortSignal): void => {
    if (persistenceFailure) throw persistenceFailure.error;
    if (signal.aborted) throw aborted(signal);
  };

  try {
    if (typeof runId !== 'string' || !runId.trim() || runId.length > 256) throw new Error('runId must contain 1–256 characters');
    const maxConcurrency = options.maxConcurrency ?? 4;
    if (!Number.isSafeInteger(maxConcurrency) || maxConcurrency < 1) throw new Error('maxConcurrency must be a positive integer');
    const resources = { ...options.resources };
    for (const [name, capacity] of Object.entries(resources)) {
      if (!Number.isSafeInteger(capacity) || capacity < 1) throw new Error(`Resource ${name} capacity must be a positive integer`);
    }
    const plan = copy(options.plan);
    const input = cloneJson(options.input);
    const capabilities = options.capabilities.map((capability) => ({ ...capabilityMetadata(capability), execute: capability.execute, ...(capability.reconcile ? { reconcile: capability.reconcile } : {}) }));
    await verifyWorkflowPlan(plan, { store, capabilities });
    const root = plan.workflows[plan.root]!;
    assertData(input, root.definition.input, 'Workflow input');
    releaseRun = await store.acquireRun(runId);
    const previous = await store.read(runKey);
    if (previous) {
      if (!options.resume) throw new Error(`Run ${runId} already exists; use resume explicitly`);
      record = validateStoredRun(previous.value, runId, plan, input);
      revision = previous.revision;
    } else {
      if (options.resume) throw new Error(`Run ${runId} does not exist`);
      const now = Date.now();
      record = { formatVersion: 1, id: runId, plan, input, status: 'running', nodes: {}, events: [], createdAt: now, updatedAt: now };
    }
    await persist((next) => { next.status = 'running'; delete next.error; delete next.output; }, {
      type: previous ? 'run_resumed' : 'run_started', data: { planHash: plan.hash },
    });
    check(controller.signal);

    const byCapability = new Map(capabilities.map((capability) => [capability.id, capability]));
    const leaves = new Semaphore(maxConcurrency);
    const resourcePools = new Map<string, Semaphore>();
    const attemptsUsed = new Map<string, number>();
    const namedResource = (name: string): Semaphore => {
      let semaphore = resourcePools.get(name);
      if (!semaphore) { semaphore = new Semaphore(resources[name] ?? 1); resourcePools.set(name, semaphore); }
      return semaphore;
    };

    const flow = async (key: string, workflowInput: JsonObject, prefix: string, signal: AbortSignal): Promise<JsonObject> => {
      check(signal);
      const locked = plan.workflows[key]!;
      const definition = locked.definition;
      assertData(workflowInput, definition.input, `Workflow ${key} input`);
      const terminalSaved = new Set<string>();
      const nodeByName = new Map(definition.nodes.map((node) => [node.name, node]));
      const pathOf = (name: string) => prefix ? `${prefix}/${name}` : name;
      const fingerprint = (node: PlannedWorkflowNode, outputs: JsonObject): string => hash({
        input: workflowInput,
        upstream: Object.fromEntries((node.depends_on ?? []).filter((name) => Object.hasOwn(outputs, name)).map((name) => [name, outputs[name]!])),
      });
      const nodes: WorkflowNode<JsonObject, never>[] = definition.nodes.map((node) => ({
        id: node.name, label: node.brief ?? node.name, kind: node.icon_hint ?? ((node.type === 'llm' || node.type === 'agent') ? 'llm' : 'apply'),
        depends_on: node.depends_on, trigger_rule: node.trigger_rule,
        when: node.when ? (outputs) => canonicalJson(resolveBinding(node.when!.binding, workflowInput, outputs)) === canonicalJson(node.when!.equals) : undefined,
        // Sub-workflows are handlers with isolated contexts. The DAG executor
        // handles their dependency graph; no remote/dynamic resolver is consulted.
        handler: async ({ ctx: outputs }) => {
          const nodePath = pathOf(node.name);
          let inputHash = fingerprint(node, outputs);
          let attempt = record!.nodes[nodePath]?.attempt ?? 0;
          try {
            check(signal);
            let mapped = resolveBindings(node.inputs ?? {}, workflowInput, outputs);
            if ((node.type === 'llm' || node.type === 'agent')) {
              if (['prompt', 'tools', 'produces'].some((key) => Object.hasOwn(mapped, key))) throw new Error(`${nodePath}: inputs cannot override prompt, tools or produces`);
              if (!node.prompt || !node.prompt.template.trim()) throw new Error(`${nodePath}: llm nodes require a prompt template`);
              mapped.prompt = cloneJson(json(node.prompt));
              mapped.tools = cloneJson(json(node.tools ?? []));
              if (node.produces !== undefined) mapped.produces = cloneJson(node.produces);
            }
            const cliTemplate = node.type === 'remote-cli' ? locked.remoteCliTemplates?.[node.name] : undefined;
            if (cliTemplate) {
              assertData(mapped, cliTemplate.definition.input, `${nodePath} template input`);
              mapped = resolveBindings(cliTemplate.definition.inputs, mapped, {});
            }
            if (node.config !== undefined) {
              if (Object.hasOwn(mapped, 'config')) throw new Error(`${nodePath}: inputs cannot override config`);
              mapped.config = cloneJson(node.config);
            }
            inputHash = hash(mapped);
            const childKey = node.type === 'sub-workflow' ? locked.children[node.name] : undefined;
            const capability = node.type === 'sub-workflow' ? undefined : byCapability.get(node.type === 'code' ? node.function! : node.runner ?? node.type);
            if (node.type === 'sub-workflow' ? !childKey : !capability) throw new Error(`${nodePath}: missing locked execution target`);
            const inputSchema = childKey ? plan.workflows[childKey]!.definition.input : capability!.input;
            const outputSchema = childKey ? plan.workflows[childKey]!.definition.output : capability!.output;
            assertData(mapped, inputSchema, `${nodePath} input`);
            const cached = record!.nodes[nodePath];
            if (cached?.status === 'completed' && cached.inputHash === inputHash && Object.hasOwn(cached, 'output')
              && validateData(cached.output, outputSchema).length === 0) {
              await persist(() => {}, { type: 'node_reused', nodePath, data: { inputHash } });
              terminalSaved.add(node.name);
              return { [node.name]: cloneJson(cached.output!) };
            }
            let needsReconciliation = capability?.recovery === 'reconcile' && !!cached && ['running', 'uncertain'].includes(cached.status);
            if (needsReconciliation && cached!.inputHash !== inputHash) throw new Error(`${nodePath}: cannot reconcile an operation with changed inputs`);
            const budget = 1 + (node.retry?.attempts ?? 0);
            while ((attemptsUsed.get(nodePath) ?? 0) < budget) {
              check(signal);
              const used = (attemptsUsed.get(nodePath) ?? 0) + 1;
              attemptsUsed.set(nodePath, used);
              attempt++;
              await persist((next) => {
                next.nodes[nodePath] = { status: 'running', attempt, inputHash, startedAt: Date.now() };
              }, { type: 'node_started', nodePath, data: { attempt, inputHash } });
              check(signal);
              const attemptController = new AbortController();
              const cancelAttempt = () => attemptController.abort(signal.reason);
              signal.addEventListener('abort', cancelAttempt, { once: true });
              if (signal.aborted) cancelAttempt();
              const timer = options.ignoreExecutionTimeouts || node.timeout_ms === undefined ? undefined : setTimeout(() => {
                const error = new Error(`${nodePath} timed out after ${node.timeout_ms}ms`);
                error.name = 'WorkflowNodeTimeoutError';
                attemptController.abort(error);
              }, node.timeout_ms);
              let releaseResource: (() => void) | undefined;
              let releaseLeaf: (() => void) | undefined;
              let emitOpen = false;
              const cleanupAttempt = () => {
                emitOpen = false;
                if (timer !== undefined) clearTimeout(timer);
                signal.removeEventListener('abort', cancelAttempt);
                releaseLeaf?.();
                releaseLeaf = undefined;
                releaseResource?.();
                releaseResource = undefined;
              };
              try {
                let output: JsonValue;
                try {
                  if (childKey) {
                    if (node.repeat) {
                      let childInput = cloneJson(mapped);
                      let done = false;
                      output = {};
                      for (let iteration = 1; iteration <= node.repeat.max_iterations; iteration++) {
                        const childOutput = await flow(childKey, childInput, `${nodePath}/iteration-${iteration}`, attemptController.signal);
                        output = childOutput;
                        if (canonicalJson(resolveBinding(node.repeat.until.binding, childOutput, {})) === canonicalJson(node.repeat.until.equals)) { done = true; break; }
                        childInput = childOutput;
                      }
                      if (!done) throw new Error(`${nodePath}: repeat budget exhausted`);
                    } else output = await flow(childKey, cloneJson(mapped), nodePath, attemptController.signal);
                  } else {
                    if (capability!.resource) releaseResource = await namedResource(capability!.resource).acquire(attemptController.signal);
                    releaseLeaf = await leaves.acquire(attemptController.signal);
                    check(attemptController.signal);
                    emitOpen = true;
                    const executionContext = {
                      runId, nodePath, attempt,
                      operationId: hash({ runId, nodePath, inputHash }),
                      signal: attemptController.signal,
                      emit: (data: JsonObject) => {
                        if (!emitOpen) return;
                        const safeData = cloneJson(data);
                        assertData(safeData, { type: 'object' }, 'Capability event');
                        void persist(() => {}, { type: 'capability_event', nodePath, data: safeData }).catch(() => {});
                      },
                    };
                    if (needsReconciliation) {
                      const reconciliation = await capability!.reconcile!(cloneJson(mapped), executionContext);
                      if (!reconciliation || !['completed', 'not-started', 'unknown'].includes(reconciliation.status)) throw new Error(`${nodePath}: invalid reconciliation result`);
                      if (reconciliation.status === 'unknown') throw new Error(`${nodePath}: operation remains uncertain${reconciliation.reason ? ': ' + reconciliation.reason : ''}`);
                      needsReconciliation = false;
                      output = reconciliation.status === 'completed' ? reconciliation.output : await capability!.execute(cloneJson(mapped), executionContext);
                    } else output = await capability!.execute(cloneJson(mapped), executionContext);
                  }
                } finally { cleanupAttempt(); }
                check(attemptController.signal);
                const safeOutput = cloneJson(output);
                assertData(safeOutput, outputSchema, `${nodePath} output`);
                await persist((next) => {
                  next.nodes[nodePath] = { ...next.nodes[nodePath]!, status: 'completed', output: safeOutput, completedAt: Date.now() };
                }, { type: 'node_completed', nodePath, data: { attempt } });
                terminalSaved.add(node.name);
                return { [node.name]: safeOutput };
              } catch (caught) {
                const error = persistenceFailure?.error ?? (attemptController.signal.aborted ? aborted(attemptController.signal) : caught);
                if (persistenceFailure) throw error;
                await persist((next) => {
                  next.nodes[nodePath] = { status: capability?.recovery === 'reconcile' ? 'uncertain' : 'failed', attempt, inputHash, error: message(error), completedAt: Date.now() };
                }, { type: 'node_attempt_failed', nodePath, data: { attempt, error: message(error) } });
                needsReconciliation = capability?.recovery === 'reconcile';
                if (signal.aborted || used >= budget) throw error;
              } finally {
                cleanupAttempt();
              }
              const configured = node.retry?.backoff_ms;
              const backoff = configured?.length ? configured[Math.min(used - 1, configured.length - 1)]! : Math.min(30_000, 500 * 2 ** (used - 1));
              await delay(backoff, signal);
            }
            throw new Error(`${nodePath}: automatic retry budget exhausted`);
          } catch (error) {
            if (!persistenceFailure) {
              await persist((next) => {
                next.nodes[nodePath] = { status: ['running', 'uncertain'].includes(next.nodes[nodePath]?.status ?? '') ? 'uncertain' : 'failed', attempt, inputHash, error: message(error), completedAt: Date.now() };
              }, { type: 'node_failed', nodePath, data: { error: message(error) } });
            }
            terminalSaved.add(node.name);
            throw error;
          }
        },
      }));
      const outputs = await executeWorkflow<JsonObject, never>({
        workflow: { id: key, nodes }, initialCtx: {}, emit: () => {}, signal, maxConcurrency,
        onCheckpoint: async (checkpoint) => {
          for (const [name, status] of Object.entries(checkpoint.nodeStatuses)) {
            if (terminalSaved.has(name) || (status !== 'skipped' && status !== 'error')) continue;
            const planned = nodeByName.get(name)!;
            const nodePath = pathOf(name);
            const saved: WorkflowNodeRecord = {
              status: status === 'skipped' ? 'skipped' : 'failed', attempt: record!.nodes[nodePath]?.attempt ?? 0,
              inputHash: fingerprint(planned, checkpoint.ctx), completedAt: Date.now(),
              ...(status === 'error' ? { error: 'Node condition or input evaluation failed' } : {}),
            };
            await persist((next) => { next.nodes[nodePath] = saved; }, { type: status === 'skipped' ? 'node_skipped' : 'node_failed', nodePath });
            terminalSaved.add(name);
          }
          await queue;
          check(signal);
        },
      });
      check(signal);
      const output = resolveBindings(definition.outputs, workflowInput, outputs);
      assertData(output, definition.output, `Workflow ${key} output`);
      return output;
    };

    const output = await flow(plan.root, input, '', controller.signal);
    await queue;
    check(controller.signal);
    await persist((next) => { next.status = 'succeeded'; next.output = output; }, { type: 'run_succeeded' });
    return copy(record!);
  } catch (caught) {
    // executeWorkflow and nested handlers drain before reaching this point.
    await queue.catch(() => {});
    const error = persistenceFailure?.error ?? caught;
    if (record && revision !== null) {
      const next = copy(record);
      next.status = options.signal?.aborted && !persistenceFailure ? 'cancelled' : 'failed';
      next.error = message(error);
      next.updatedAt = Date.now();
      delete next.output;
      const event: WorkflowRunEvent = { sequence: next.events.length + 1, type: `run_${next.status}`, at: next.updatedAt, data: { error: next.error } };
      next.events.push(event);
      try {
        const stored = await store.compareAndSwap(runKey, revision, json(next));
        revision = stored.revision;
        record = next;
        notify(event);
      } catch { /* A failing store cannot certify a terminal record; preserve the original error. */ }
    }
    throw new WorkflowRunError(runId, error);
  } finally {
    options.signal?.removeEventListener('abort', cancel);
    releaseRun?.();
  }
}

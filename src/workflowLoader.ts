/**
 * Workflow loader — parses a YAML workflow file into an executable `Workflow`
 * for `dagExecutor`. It binds each node's executor from its declared `type`
 * (the YAML never names a handler function):
 *
 *   - `type: llm`          → `opts.llmRunner` (reads `node.spec` at run time)
 *   - `type: code`         → `opts.codeOps[function]`
 *   - `type: sub-workflow` → `opts.subworkflowRunner` (expansion placeholder)
 *
 * The same schema is used for the top-level workflow and for every design-
 * system sub-workflow, so nesting is uniform.
 */

import { parse as parseYaml } from 'yaml';

import {
  ICON_HINTS,
  isWorkflowNodeType,
  TRIGGER_RULES,
} from './workflowSchema';
import type {
  NodeHandler,
  NodeType,
  SubworkflowRef,
  TriggerRule,
  Workflow,
  WorkflowContext,
  WorkflowNode,
  WorkflowPromptSpec,
} from './dagExecutor';
import { validateWorkflowYaml } from './validateWorkflow';

/* ========================================================================== */
/* New node-graph schema                                                      */
/* ========================================================================== */

type IconHint = WorkflowNode<WorkflowContext, unknown>['kind'];

// The runtime schema in workflowSchema.ts is the single source of truth for
// field names and valid values. The loader casts parsed YAML through this type
// after its own runtime validation, so there's no duplication.
interface YamlPromptSpec {
  template?: string;
  instructions?: string;
  checks?: string;
}

interface YamlNode {
  name: string;
  brief?: string;
  icon_hint?: IconHint;
  type: NodeType;
  function?: string;
  depends_on?: string[];
  trigger_rule?: TriggerRule;
  max_attempts?: number;
  retry?: { attempts: number; backoff_ms?: number[] };
  loop?: { until_context_key?: string; max_iterations?: number };
  tools?: string | string[];
  produces?: string[];
  prompt?: YamlPromptSpec;
  subworkflow?: SubworkflowRef;
}

interface YamlWorkflow {
  name?: string;
  id?: string;
  description?: string;
  nodes: YamlNode[];
}

export interface LoadWorkflowOptions<Context extends WorkflowContext, TEvent> {
  /** Deterministic code-op handlers, keyed by `function` name. */
  codeOps: Record<string, NodeHandler<Context, TEvent>>;
  /** Explicit handlers for agent and namespaced custom node categories. */
  nodeRunners?: Record<string, NodeHandler<Context, TEvent>>;
  /** Bound to every `type: llm` node; reads `node.spec` / `node.toolSet` / `node.produces`. */
  llmRunner?: NodeHandler<Context, TEvent>;
  /** Bound to every `type: sub-workflow` node (defaults to a forward no-op). */
  subworkflowRunner?: NodeHandler<Context, TEvent>;
  /** Override the workflow id (YAML usually carries `name`). */
  id?: string;
  templates?: Set<string>;
  templateRequiredFields?: Readonly<Record<string, readonly ('instructions' | 'checks')[]>>;
  subworkflowSources?: Set<string>;
}

function isIconHint(s: unknown): s is IconHint {
  return typeof s === 'string' && (ICON_HINTS as readonly string[]).includes(s);
}

function isNodeType(s: unknown): s is NodeType {
  return isWorkflowNodeType(s);
}

function isTriggerRule(s: unknown): s is TriggerRule {
  return typeof s === 'string' && (TRIGGER_RULES as readonly string[]).includes(s);
}

function buildLoop<Context extends WorkflowContext>(
  cfg: { until_context_key?: string; max_iterations?: number },
  path: string,
): WorkflowNode<Context, unknown>['loop'] {
  if (cfg.max_iterations !== undefined && (!Number.isSafeInteger(cfg.max_iterations) || cfg.max_iterations <= 0)) {
    throw new Error(`${path}: 'loop.max_iterations' must be a positive integer`);
  }
  if (cfg.until_context_key !== undefined && typeof cfg.until_context_key !== 'string') {
    throw new Error(`${path}: 'loop.until_context_key' must be a string`);
  }
  const key = cfg.until_context_key;
  return {
    max_iterations: cfg.max_iterations,
    until: (ctx) => (key ? !!(ctx as Record<string, unknown>)[key] : true),
  };
}

function buildRetry(
  cfg: { attempts: number; backoff_ms?: number[] },
  path: string,
): WorkflowNode<WorkflowContext, unknown>['retry'] {
  if (!Number.isSafeInteger(cfg.attempts) || cfg.attempts < 0) {
    throw new Error(`${path}: 'retry.attempts' must be a non-negative integer`);
  }
  let backoffMs: ((attempt: number) => number) | undefined;
  if (Array.isArray(cfg.backoff_ms)) {
    if (cfg.backoff_ms.some((value) => !Number.isFinite(value) || value < 0)) throw new Error(`${path}: invalid retry.backoff_ms`);
    const arr = cfg.backoff_ms.slice();
    backoffMs = (attempt) => {
      const idx = Math.min(attempt - 1, arr.length - 1);
      const v = arr[idx];
      return typeof v === 'number' ? v : 0;
    };
  }
  return { attempts: cfg.attempts, backoffMs };
}

/**
 * Parse a node-graph workflow YAML into an executable `Workflow`. Validates
 * per-type required fields and binds each node's executor from `type`.
 */
export function loadWorkflow<Context extends WorkflowContext, TEvent>(
  yamlText: string,
  opts: LoadWorkflowOptions<Context, TEvent>,
): Workflow<Context, TEvent> {
  const raw = parseYaml(yamlText);
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('workflow YAML must be a top-level mapping');
  }
  const data = raw as YamlWorkflow;

  if (!Array.isArray(data.nodes) || data.nodes.length === 0) {
    throw new Error('workflow YAML requires a non-empty `nodes:` array');
  }

  const requestedTools = data.nodes.flatMap((node) => node && typeof node === 'object' ? (Array.isArray(node.tools) ? node.tools : typeof node.tools === 'string' ? [node.tools] : []) : []);
  const diagnostics = validateWorkflowYaml(yamlText, {
    codeOps: new Set(Object.keys(opts.codeOps)), toolNames: new Set(requestedTools), toolSets: new Set(),
    namedWorkflows: new Set(data.nodes.flatMap((node) => node?.subworkflow?.name ? [node.subworkflow.name] : [])),
    staticKeys: new Set(), dynamicRefPrefixes: [], validateReferences: false,
    templates: opts.templates, templateRequiredFields: opts.templateRequiredFields, subworkflowSources: opts.subworkflowSources,
  });
  if (diagnostics.length) throw new Error(diagnostics.join('\n'));

  const seen = new Set<string>();
  const nodes: WorkflowNode<Context, TEvent>[] = data.nodes.map((yn, idx) => {
    const where = `nodes[${idx}] (${yn.name ?? 'unnamed'})`;
    if (yn.type === 'remote-cli') throw new Error(`${where}: remote-cli nodes require compileWorkflowPlan / executeWorkflowPlan`);
    if (['inputs', 'when', 'timeout_ms', 'runner', 'repeat', 'config'].some((key) => Object.hasOwn(yn, key))) {
      throw new Error(`${where}: portable node bindings and execution options require compileWorkflowPlan / executeWorkflowPlan`);
    }

    if (typeof yn.name !== 'string' || yn.name.length === 0) {
      throw new Error(`${where}: missing string 'name'`);
    }
    if (yn.name.includes('/')) {
      throw new Error(`${where}: 'name' may not contain '/' (reserved as the namespace separator)`);
    }
    if (seen.has(yn.name)) throw new Error(`${where}: duplicate node name "${yn.name}"`);
    seen.add(yn.name);

    if (yn.brief !== undefined && (typeof yn.brief !== 'string' || yn.brief.length === 0)) {
      throw new Error(`${where}: missing string 'brief'`);
    }
    if (yn.icon_hint !== undefined && !isIconHint(yn.icon_hint)) {
      throw new Error(`${where}: invalid 'icon_hint' (${String(yn.icon_hint)})`);
    }
    if (!isNodeType(yn.type)) {
      throw new Error(`${where}: invalid 'type' (${String(yn.type)}) — expected llm | code | sub-workflow`);
    }
    if (yn.depends_on !== undefined && !Array.isArray(yn.depends_on)) {
      throw new Error(`${where}: 'depends_on' must be an array of strings`);
    }
    if (yn.trigger_rule !== undefined && !isTriggerRule(yn.trigger_rule)) {
      throw new Error(`${where}: invalid 'trigger_rule' (${yn.trigger_rule})`);
    }

    const loop = yn.loop ? buildLoop<Context>(yn.loop, where) : undefined;
    const retry = yn.retry ? buildRetry(yn.retry, where) : undefined;

    // ── Bind executor from type ──────────────────────────────────────────
    let handler: NodeHandler<Context, TEvent>;
    let spec: WorkflowPromptSpec | undefined;

    switch (yn.type) {
      case 'agent':
      case 'llm': {
        if (!yn.prompt || !isTemplate(yn.prompt.template)) {
          throw new Error(`${where}: 'type: llm' requires a non-empty prompt.template`);
        }
        if (yn.tools === undefined) {
          throw new Error(`${where}: 'type: llm' requires 'tools'`);
        }
        const agentRunner = yn.type === 'agent' ? opts.nodeRunners?.agent ?? opts.llmRunner : opts.llmRunner;
        if (!agentRunner) {
          throw new Error(`${where}: 'type: llm' node but no llmRunner provided to loadWorkflow`);
        }
        spec = {
          template: yn.prompt.template,
          instructions: yn.prompt.instructions,
          checks: yn.prompt.checks,
          produces: yn.produces,
        };
        handler = agentRunner;
        break;
      }
      case 'code': {
        if (typeof yn.function !== 'string' || yn.function.length === 0) {
          throw new Error(`${where}: 'type: code' requires a 'function' name`);
        }
        const op = opts.codeOps[yn.function];
        if (!op) {
          throw new Error(
            `${where}: function '${yn.function}' not registered. Known: ${Object.keys(opts.codeOps).join(', ') || '(none)'}`,
          );
        }
        handler = op;
        break;
      }
      case 'sub-workflow': {
        if (!yn.subworkflow || typeof yn.subworkflow.source !== 'string' || !yn.subworkflow.source.length) {
          throw new Error(`${where}: 'type: sub-workflow' requires subworkflow.source`);
        }
        // Until splicing (Phase D) is wired, a sub-workflow node forwards context unchanged.
        handler = opts.subworkflowRunner ?? (async () => ({}) as Partial<Context>);
        break;
      }
      default: {
        const registered = opts.nodeRunners?.[yn.type];
        if (!registered) throw new Error(`${where}: node type ${yn.type} has no registered runner`);
        handler = registered;
      }
    }

    return {
      id: yn.name,
      label: yn.brief ?? yn.name,
      kind: yn.icon_hint ?? (yn.type === 'llm' ? 'llm' : 'apply'),
      depends_on: yn.depends_on,
      trigger_rule: yn.trigger_rule,
      maxAttempts: yn.max_attempts,
      loop,
      retry,
      handler,
      type: yn.type,
      fn: yn.function,
      spec,
      toolSet: yn.tools,
      produces: yn.produces,
      untilContextKey: yn.loop?.until_context_key,
      subworkflow: yn.subworkflow,
    };
  });

  // ── Auto-compute context_files from upstream produces ──────────────────
  // For each LLM node, accumulate all `produces` from ancestor nodes
  // (transitively via depends_on). This gives the LLM a hint about which
  // workspace files are available from previous steps.
  const nodeMap = new Map(nodes.map((n) => [n.id, n]));
  for (const node of nodes) {
    if (node.type !== 'llm' || !node.spec) continue;
    const accumulated = new Set<string>();
    const visited = new Set<string>();
    const queue = [...(node.depends_on ?? [])];
    while (queue.length > 0) {
      const depId = queue.shift()!;
      if (visited.has(depId)) continue;
      visited.add(depId);
      const dep = nodeMap.get(depId);
      if (!dep) continue;
      if (dep.produces) {
        for (const f of dep.produces) accumulated.add(f);
      }
      if (dep.depends_on) {
        for (const parentId of dep.depends_on) queue.push(parentId);
      }
    }
    if (accumulated.size > 0) {
      node.spec.context_files = [...accumulated];
    }
  }

  return {
    id: opts.id ?? data.id ?? data.name ?? 'workflow',
    nodes,
  };
}

function isTemplate(s: unknown): s is string {
  return typeof s === 'string' && s.length > 0;
}

/**
 * Core workflow validation logic — validates a parsed workflow object against
 * the schema + semantic rules (graph cycles, tool resolution, inline includes).
 *
 * Extracted from the build script so it can be unit-tested with crafted YAML
 * without filesystem dependencies.
 */

import { parse as parseYaml } from 'yaml';

import {
  WORKFLOW_SCHEMA,
  NODE_SCHEMA,
  isWorkflowNodeType,
  validateObject,
} from './workflowSchema';

/* ── Configuration (injected by caller so tests can define their own) ─────── */

export interface ValidatorConfig {
  /** Known tool set names (e.g. 'buildAppToolSet'). */
  toolSets: Set<string>;
  /** Known individual tool names (e.g. 'write_file'). */
  toolNames: Set<string>;
  /** Known code-node function names (e.g. 'writeFiles'). */
  codeOps: Set<string>;
  /** Prefixes for refs resolved dynamically at runtime (e.g. 'bundle/', 'workspace/'). */
  dynamicRefPrefixes: string[];
  /** Known static file keys (e.g. 'prompts/build/preamble.md', 'designPrinciple/uxMindset.md'). */
  staticKeys: Set<string>;
  /** Named workflows registered for sub-workflow references. */
  namedWorkflows: Set<string>;
  /** Domain vocabularies are owned by the consumer, not the DAG engine. */
  templates?: Set<string>;
  templateRequiredFields?: Readonly<Record<string, readonly ('instructions' | 'checks')[]>>;
  subworkflowSources?: Set<string>;
  validateReferences?: boolean;
}

/** Regex matching `@path/to/thing` inline includes (same as promptAssembler). */
const INLINE_INCLUDE_RE = /^(\s*)@([\w\-]+(?:\/[\w\-.]+)+)\s*$/gm;

function refResolves(ref: string, cfg: ValidatorConfig): boolean {
  if (cfg.staticKeys.has(ref)) return true;
  return cfg.dynamicRefPrefixes.some((p) => ref.startsWith(p));
}

/**
 * Validate a workflow YAML string. Returns all errors found (empty = valid).
 * `label` is used as a prefix in error messages (typically a filename).
 */
export function validateWorkflowYaml(
  yamlContent: string,
  cfg: ValidatorConfig,
  label = 'workflow',
): string[] {
  const errors: string[] = [];
  const push = (m: string) => errors.push(`${label}: ${m}`);

  let raw: unknown;
  try {
    raw = parseYaml(yamlContent);
  } catch (e) {
    return [`${label}: YAML parse error — ${(e as Error).message}`];
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return [`${label}: top-level must be a mapping`];
  }

  // ── Schema-driven top-level validation ──
  const topErrors = validateObject(raw as Record<string, unknown>, WORKFLOW_SCHEMA, label);
  for (const e of topErrors) push(e.message);

  const nodes = (raw as { nodes?: unknown }).nodes;
  if (!Array.isArray(nodes) || nodes.length === 0) {
    return [`${label}: requires a non-empty 'nodes' array`];
  }

  // ── Per-node validation ──
  const names = new Set<string>();
  for (const n of nodes as Record<string, unknown>[]) {
    if (!n || typeof n !== 'object' || Array.isArray(n)) {
      push('each node must be a mapping');
      continue;
    }
    const name = typeof n.name === 'string' ? n.name : '(unnamed)';
    const at = (m: string) => push(`node "${name}" ${m}`);

    // Schema-driven field + type checks
    const nodePath = `${label}: node "${name}"`;
    const nodeErrors = validateObject(n, NODE_SCHEMA, nodePath);
    for (const e of nodeErrors) at(e.message);
    for (const [field, minimum] of [['max_attempts', 1], ['max_ask_user', 0], ['timeout_ms', 1]] as const) {
      if (n[field] !== undefined && (!Number.isSafeInteger(n[field]) || Number(n[field]) < minimum)) at(`${field} must be an integer >= ${minimum}`);
    }
    for (const [field, count, minimum] of [['retry', 'attempts', 0], ['loop', 'max_iterations', 1]] as const) {
      const policy = n[field] as Record<string, unknown> | undefined;
      if (field === 'loop' && policy?.[count] === undefined) continue;
      if (policy && (!Number.isSafeInteger(policy[count]) || Number(policy[count]) < minimum)) at(`${field}.${count} must be an integer >= ${minimum}`);
    }

    // Structural: unique names, no '/'
    if (typeof n.name === 'string' && n.name.length > 0) {
      if (n.name.includes('/')) at('`name` may not contain "/"');
      if (names.has(n.name)) at('duplicate node name');
      names.add(n.name);
    }

    // Skip semantic checks if type is invalid
    if (!isWorkflowNodeType(n.type)) { at('invalid node type; custom types must be namespaced'); continue; }

    if (n.type !== 'remote-cli' && Object.hasOwn(n, 'template')) at('`template` is exclusive to type:remote-cli');
    if (n.type === 'remote-cli') {
      for (const field of ['function', 'subworkflow', 'prompt', 'tools', 'produces', 'max_ask_user']) {
        if (Object.hasOwn(n, field)) at(`type:remote-cli cannot contain ${field}`);
      }
    }

    // ── type: llm ──
    if (n.type === 'llm' || n.type === 'agent') {
      if (n.tools === undefined) at('type:llm requires `tools`');
      const toolList = Array.isArray(n.tools) ? n.tools : n.tools !== undefined ? [n.tools] : [];
      for (const t of toolList) {
        if (!cfg.toolSets.has(t as string) && !cfg.toolNames.has(t as string)) {
          at(`unknown tool/tool-set "${String(t)}"`);
        }
      }

      const prompt = n.prompt as Record<string, unknown> | undefined;

      const tmpl = prompt?.template;
      if (cfg.templates && tmpl !== undefined && !cfg.templates.has(String(tmpl))) at(`unknown prompt template "${String(tmpl)}"`);
      const instr = prompt?.instructions;
      for (const field of cfg.templateRequiredFields?.[String(tmpl)] ?? []) {
        if (typeof prompt?.[field] !== 'string' || !(prompt[field] as string).trim()) {
          at(`type:llm template:${String(tmpl)} requires non-empty prompt.${field}`);
        }
      }

      // Validate @path inline includes in instructions and checks
      for (const field of cfg.validateReferences === false ? [] : [instr, prompt?.checks]) {
        if (typeof field === 'string') {
          INLINE_INCLUDE_RE.lastIndex = 0;
          let m: RegExpExecArray | null;
          while ((m = INLINE_INCLUDE_RE.exec(field)) !== null) {
            const path = m[2];
            if (path && !refResolves(path, cfg)) {
              at(`unresolved inline include "@${path}"`);
            }
          }
        }
      }

    // ── type: code ──
    } else if (n.type === 'code') {
      if (typeof n.function !== 'string' || !cfg.codeOps.has(n.function)) {
        at(`type:code requires a known function (got "${String(n.function)}"; known: ${[...cfg.codeOps].join(', ')})`);
      }

    // ── type: sub-workflow ──
    } else if (n.type === 'sub-workflow') {
      const sub = n.subworkflow as Record<string, unknown> | undefined;
      if (sub && typeof sub === 'object') {
        if (cfg.subworkflowSources && !cfg.subworkflowSources.has(String(sub.source))) at(`unknown subworkflow source "${String(sub.source)}"`);
        if (sub.source === 'named' && !cfg.namedWorkflows.has(String(sub.name))) {
          at(`subworkflow.source:named targets unknown workflow "${String(sub.name)}"`);
        }
      } else {
        at('type:sub-workflow requires a `subworkflow` object');
      }
    }
  }

  // ── Graph: depends_on resolves + no cycle (Kahn) ──
  const indeg = new Map<string, number>();
  const children = new Map<string, string[]>();
  for (const n of nodes as Record<string, unknown>[]) {
    if (!n || typeof n !== 'object' || Array.isArray(n)) continue;
    if (typeof n.name === 'string') {
      indeg.set(n.name, 0);
      if (!children.has(n.name)) children.set(n.name, []);
    }
  }
  for (const n of nodes as Record<string, unknown>[]) {
    if (!n || typeof n !== 'object' || Array.isArray(n)) continue;
    if (typeof n.name !== 'string') continue;
    const deps = Array.isArray(n.depends_on) ? (n.depends_on as unknown[]) : [];
    for (const d of deps) {
      if (typeof d !== 'string' || !indeg.has(d)) {
        push(`node "${n.name}" depends on unknown node "${String(d)}"`);
        continue;
      }
      indeg.set(n.name, (indeg.get(n.name) ?? 0) + 1);
      children.get(d)!.push(n.name);
    }
  }
  const ready = [...indeg].filter(([, d]) => d === 0).map(([k]) => k);
  let visited = 0;
  while (ready.length) {
    const id = ready.shift()!;
    visited++;
    for (const c of children.get(id) ?? []) {
      indeg.set(c, (indeg.get(c) ?? 0) - 1);
      if (indeg.get(c) === 0) ready.push(c);
    }
  }
  if (visited !== indeg.size) push('dependency cycle detected');

  return errors;
}

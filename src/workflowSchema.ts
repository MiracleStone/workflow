/**
 * Workflow YAML schema — single source of truth for field names, types, and
 * optionality. Written as `as const` objects so TypeScript can derive both:
 *   1. Runtime reflection (field enumeration, type checks, enum validation)
 *   2. Compile-time types (the TS interfaces the loader uses)
 *
 * Adding a new field? Add it to the schema const below. The validator checks
 * it at build time; the loader gets the TS type automatically.
 */

/* ── Schema definition DSL ────────────────────────────────────────────────── */

type FieldType = 'string' | 'number' | 'boolean' | 'string[]' | 'number[]' | 'string|string[]' | 'object' | 'object[]';

interface FieldDef {
  readonly type: FieldType;
  readonly required?: boolean;
  readonly enum?: readonly string[];
  readonly schema?: SchemaShape;
  readonly label?: string;
}

type SchemaShape = { readonly [key: string]: FieldDef };

/* ── Schema definitions (as const — preserves literal types) ──────────────── */

export const PROMPT_SCHEMA = {
  template: { type: 'string', required: true },
  instructions: { type: 'string' },
  checks: { type: 'string' },
} as const satisfies SchemaShape;

export const SUBWORKFLOW_SCHEMA = {
  source: { type: 'string', required: true },
  name: { type: 'string' },
  version: { type: 'string' },
} as const satisfies SchemaShape;

export const REMOTE_CLI_TEMPLATE_REF_SCHEMA = {
  name: { type: 'string', required: true },
  version: { type: 'string', required: true },
} as const satisfies SchemaShape;

export const NODE_SCHEMA = {
  name: { type: 'string', required: true },
  brief: { type: 'string' },
  icon_hint: { type: 'string', enum: ['setup', 'llm', 'parse', 'validate', 'apply', 'finalize'] },
  description: { type: 'string' },
  type: { type: 'string', required: true },
  config: { type: 'object' },
  repeat: { type: 'object', schema: { max_iterations: { type: 'number', required: true }, until: { type: 'object', required: true } } },
  function: { type: 'string' },
  runner: { type: 'string' },
  template: { type: 'object', schema: REMOTE_CLI_TEMPLATE_REF_SCHEMA },
  inputs: { type: 'object' },
  when: { type: 'object' },
  timeout_ms: { type: 'number' },
  depends_on: { type: 'string[]' },
  trigger_rule: { type: 'string', enum: ['all_success', 'one_success', 'none_failed_min_one_success', 'all_done'] },
  max_attempts: { type: 'number' },
  retry: { type: 'object', schema: {
    attempts: { type: 'number', required: true },
    backoff_ms: { type: 'number[]' },
  } },
  loop: { type: 'object', schema: {
    until_context_key: { type: 'string' },
    max_iterations: { type: 'number' },
  } },
  tools: { type: 'string|string[]' },
  produces: { type: 'string[]' },
  prompt: { type: 'object', schema: PROMPT_SCHEMA },
  subworkflow: { type: 'object', schema: SUBWORKFLOW_SCHEMA },
} as const satisfies SchemaShape;

export const WORKFLOW_SCHEMA = {
  name: { type: 'string' },
  id: { type: 'string' },
  description: { type: 'string' },
  version: { type: 'string' },
  tags: { type: 'string[]' },
  applicability: { type: 'string' },
  input: { type: 'object' },
  output: { type: 'object' },
  outputs: { type: 'object' },
  nodes: { type: 'object[]', required: true, label: 'nodes array' },
} as const satisfies SchemaShape;

/* ── Enum value arrays (derived from schema — NOT duplicated) ─────────────── */

export const ICON_HINTS = NODE_SCHEMA.icon_hint.enum;
export const NODE_TYPES = ['agent', 'llm', 'code', 'sub-workflow', 'remote-cli'] as const;
export function isWorkflowNodeType(value: unknown): value is import('./dagExecutor').NodeType {
  return typeof value === 'string' && ((NODE_TYPES as readonly string[]).includes(value)
    || /^[a-zA-Z][a-zA-Z0-9_-]*(?:\.[a-zA-Z][a-zA-Z0-9_-]*)+$/.test(value));
}
export const TRIGGER_RULES = NODE_SCHEMA.trigger_rule.enum;

/* ── Runtime validation helpers ───────────────────────────────────────────── */

export interface SchemaError {
  path: string;
  message: string;
}

/** Get the set of allowed field names for a schema. */
export function allowedFields(schema: SchemaShape): Set<string> {
  return new Set(Object.keys(schema));
}

/**
 * Validate a single field value against its definition.
 * Returns an error message or null if valid.
 */
function checkFieldType(key: string, value: unknown, def: FieldDef): string | null {
  if (value === undefined || value === null) {
    return def.required ? `missing required field "${key}"` : null;
  }

  switch (def.type) {
    case 'string':
      if (typeof value !== 'string') return `"${key}" must be a string (got ${typeof value})`;
      if (def.required && value.length === 0) return `"${key}" must be a non-empty string`;
      break;
    case 'number':
      if (typeof value !== 'number' || !Number.isFinite(value)) return `"${key}" must be a finite number (got ${typeof value})`;
      break;
    case 'boolean':
      if (typeof value !== 'boolean') return `"${key}" must be a boolean (got ${typeof value})`;
      break;
    case 'string[]':
      if (!Array.isArray(value)) return `"${key}" must be an array (got ${typeof value})`;
      for (let i = 0; i < value.length; i++) {
        if (typeof value[i] !== 'string') return `"${key}[${i}]" must be a string`;
      }
      break;
    case 'number[]':
      if (!Array.isArray(value)) return `"${key}" must be an array`;
      for (let i = 0; i < value.length; i++) {
        if (typeof value[i] !== 'number' || !Number.isFinite(value[i]) || value[i] < 0) return `"${key}[${i}]" must be a non-negative finite number`;
      }
      break;
    case 'string|string[]':
      if (typeof value !== 'string' && !Array.isArray(value)) {
        return `"${key}" must be a string or string[] (got ${typeof value})`;
      }
      if (Array.isArray(value)) {
        for (let i = 0; i < value.length; i++) {
          if (typeof value[i] !== 'string') return `"${key}[${i}]" must be a string`;
        }
      }
      break;
    case 'object':
      if (typeof value !== 'object' || Array.isArray(value)) {
        return `"${key}" must be an object (got ${Array.isArray(value) ? 'array' : typeof value})`;
      }
      break;
    case 'object[]':
      if (!Array.isArray(value)) return `"${key}" must be an array (got ${typeof value})`;
      break;
  }
  return null;
}

/**
 * Validate an object against a schema. Checks for unsupported fields,
 * type mismatches, enum violations, and recurses into nested schemas.
 * Returns all errors found (does not stop at first).
 */
export function validateObject(
  obj: Record<string, unknown>,
  schema: SchemaShape,
  pathPrefix: string,
): SchemaError[] {
  const errors: SchemaError[] = [];

  // Unsupported fields
  const allowed = allowedFields(schema);
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) {
      errors.push({ path: pathPrefix, message: `unsupported field "${key}"` });
    }
  }

  // Per-field validation
  for (const [key, def] of Object.entries(schema)) {
    const value = obj[key];
    const err = checkFieldType(key, value, def);
    if (err) {
      errors.push({ path: pathPrefix, message: err });
      continue;
    }

    // Enum check
    if (def.enum && value !== undefined && value !== null && typeof value === 'string') {
      if (!def.enum.includes(value)) {
        errors.push({
          path: pathPrefix,
          message: `"${key}" must be one of [${def.enum.join(', ')}] (got "${value}")`,
        });
      }
    }

    // Recurse into nested object schema
    if (def.schema && value !== undefined && value !== null && typeof value === 'object' && !Array.isArray(value)) {
      const nested = validateObject(value as Record<string, unknown>, def.schema, `${pathPrefix}.${key}`);
      errors.push(...nested);
    }
  }

  return errors;
}

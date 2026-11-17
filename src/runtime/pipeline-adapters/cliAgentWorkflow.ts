import path from 'node:path';

import { validateData, type DataSchema, type JsonObject, type WorkflowCapability } from '@nomi-ai/workflow';

import { isPipelineAgentId, validateAgentSelection, type AgentAdapter, type AgentStage, type PipelineAgentId } from './agentAdapter.js';
import { getAgent } from './adapters/resolve.js';

export interface CliAgentWorkflowCapabilityOptions {
  id?: string;
  version?: string;
  description?: string;
  /** Caller-owned execution directory; workflow input cannot replace it. */
  repoRoot: string;
  timeoutMs: number;
  /** Only an explicit caller-owned stage can select configured remote placement. */
  stage?: AgentStage;
  allowedAgents: readonly PipelineAgentId[];
  /** Trusted local resolver, also useful for offline adapter fixtures. */
  adapterFor?: (id: PipelineAgentId) => AgentAdapter;
}

const text: DataSchema = { type: 'string', minLength: 1, maxLength: 128 * 1024 };
const names: DataSchema = { type: 'array', items: { type: 'string', minLength: 1, maxLength: 1024 } };
const tokenSchema: DataSchema = { type: 'number', minimum: 0 };

/**
 * A portable workflow chooses an agent ID; commands and authentication remain host-local.
 * tools/produces describe the prompt contract, not CLI tool permissions or OS isolation.
 * The execution host owns each CLI's tool policy; later capabilities validate artifacts.
 */
export function createCliAgentWorkflowCapability(options: CliAgentWorkflowCapabilityOptions): WorkflowCapability {
  if (!options.repoRoot.trim()) throw new Error('CLI agent capability requires a repoRoot');
  if (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 1) throw new Error('CLI agent timeoutMs must be a positive integer');
  if (options.stage !== undefined && !['author', 'elevate', 'refine', 'dispatch', 'planning'].includes(options.stage)) throw new Error('Unknown CLI agent stage');
  if (!options.allowedAgents.length || options.allowedAgents.some((id) => !isPipelineAgentId(id))) throw new Error('CLI agent capability requires valid allowedAgents');
  const allowedAgents = [...new Set(options.allowedAgents)];
  const repoRoot = path.resolve(options.repoRoot), timeoutMs = options.timeoutMs, stage = options.stage;
  const adapterFor = options.adapterFor ?? getAgent;
  const input: DataSchema = {
    type: 'object', required: ['agent', 'prompt', 'tools'], additionalProperties: false,
    properties: {
      agent: { type: 'string', enum: allowedAgents },
      model: { type: 'string', minLength: 1, maxLength: 1024 },
      prompt: {
        type: 'object', required: ['template'], additionalProperties: false,
        properties: { template: text, instructions: { type: 'string', maxLength: 128 * 1024 }, checks: { type: 'string', maxLength: 128 * 1024 } },
      },
      tools: names,
      produces: names,
    },
  };
  return {
    id: options.id ?? 'cli-agent', version: options.version ?? '1',
    description: options.description ?? 'Run one registered CLI agent in the caller-owned workspace',
    input,
    output: {
      type: 'object', required: ['agent', 'ok', 'exitCode', 'durationMs', 'summary'], additionalProperties: false,
      properties: {
        agent: { type: 'string', enum: allowedAgents }, model: { type: 'string' },
        ok: { type: 'boolean', enum: [true] }, exitCode: { type: 'number', enum: [0] },
        durationMs: { type: 'number', minimum: 0 }, summary: { type: 'string' },
        usage: { type: 'object', additionalProperties: false, properties: {
          inputTokens: tokenSchema, cachedInputTokens: tokenSchema, outputTokens: tokenSchema, reasoningOutputTokens: tokenSchema,
        } },
      },
    },
    effects: ['filesystem.write', 'model.invoke'],
    async execute(value, context) {
      const errors = validateData(value, input, 'CLI agent input');
      if (errors.length) throw new Error(errors.join('; '));
      const selection = validateAgentSelection({ agent: value.agent, ...(value.model !== undefined ? { model: value.model } : {}) });
      if (!allowedAgents.includes(selection.agent)) throw new Error('CLI agent is outside allowedAgents');
      context.signal?.throwIfAborted();
      const adapter = adapterFor(selection.agent);
      if (adapter.id !== selection.agent) throw new Error('CLI agent resolver returned a different agent');
      const prompt = value.prompt as JsonObject;
      const result = await adapter.run({
        prompt: [
          `Workflow prompt template: ${prompt.template}`,
          ...(prompt.instructions !== undefined ? [String(prompt.instructions)] : []),
          ...(prompt.checks !== undefined ? ['Checks:', String(prompt.checks)] : []),
          `Workflow tools: ${JSON.stringify(value.tools)}`,
          ...(value.produces !== undefined ? [`Expected outputs: ${JSON.stringify(value.produces)}`] : []),
        ].join('\n'),
        repoRoot, timeoutMs, stage, attempt: context.attempt, signal: context.signal, model: selection.model,
        log: (message) => context.emit({ type: 'agent.log', agent: selection.agent, message }),
        onProgress: (event) => context.emit({ type: 'agent.progress', agent: selection.agent, ...event }),
      });
      context.signal?.throwIfAborted();
      if (!result.ok || result.exitCode !== 0 || result.cleanupPending) throw new Error(`CLI agent ${selection.agent} failed: ${result.summary}`);
      const output: JsonObject = { ...selection, ok: true, exitCode: 0, durationMs: result.durationMs, summary: result.summary };
      if (result.usage) {
        output.usage = Object.fromEntries(Object.entries(result.usage).filter(([, count]) => count !== undefined));
      }
      return output;
    },
  };
}

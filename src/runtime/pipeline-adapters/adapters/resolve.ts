import { isPipelineAgentId, type PipelineAgentId, type AgentAdapter } from '../agentAdapter.js';
import { getLocalAgent } from './local.js';
import { routeAgent } from '../remote/routing.js';
export function getAgent(id: PipelineAgentId): AgentAdapter {
  if (!isPipelineAgentId(id)) throw new Error(`Invalid agent identifier: ${String(id)}`);
  return routeAgent({ id, run: input => getLocalAgent(id).run(input) });
}

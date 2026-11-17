import type { WorkflowCapability, PlannedWorkflowNode } from './planTypes';
import { isWorkflowNodeType } from './workflowSchema';

/** Explicit capability registration shared by compilers and host adapters.
 * Registration never loads code from a workflow document. */
export class WorkflowNodeRegistry {
  private readonly entries = new Map<string, WorkflowCapability>();
  constructor(capabilities: readonly WorkflowCapability[] = []) {
    for (const capability of capabilities) this.register(capability);
  }
  register(capability: WorkflowCapability): this {
    if (this.entries.has(capability.id)) throw new Error(`Duplicate capability ${capability.id}`);
    if (capability.nodeType !== undefined && (!isWorkflowNodeType(capability.nodeType) || capability.nodeType === 'sub-workflow')) throw new Error(`Invalid registered node type ${capability.nodeType}`);
    this.entries.set(capability.id, capability);
    return this;
  }
  list(): WorkflowCapability[] { return [...this.entries.values()]; }
  resolve(node: PlannedWorkflowNode): WorkflowCapability {
    const id = node.type === 'code' ? node.function : node.runner ?? node.type;
    const capability = id ? this.entries.get(id) : undefined;
    if (!capability) throw new Error(`${node.name}: missing registered executor ${id}`);
    if (capability.nodeType ? capability.nodeType !== node.type : !['code', 'agent', 'llm'].includes(node.type)) throw new Error(`${node.name}: executor ${id} cannot execute ${node.type}`);
    return capability;
  }
}

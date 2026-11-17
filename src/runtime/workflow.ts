import {
  compileWorkflowPlan,
  executeWorkflowPlan,
  WorkflowRegistry,
  type CapabilityExecutionContext,
  type CapabilityReconciliation,
  type WorkflowCapability,
  type WorkflowPlan,
  type WorkflowRunRecord,
} from "@nomi-ai/workflow";
import { FileWorkflowStore } from "@nomi-ai/workflow/node";
import { stringify } from "yaml";
import path from "node:path";
import type { LockedRun } from "./contracts.js";
import { assert, SafeError, safeCode } from "./util.js";

export class WorkflowBoundary {
  readonly store: FileWorkflowStore;
  readonly capability: WorkflowCapability;
  readonly capabilities: WorkflowCapability[];
  constructor(
    root: string,
    execute: (
      taskId: string,
      context: CapabilityExecutionContext,
    ) => Promise<{ attemptId: string; evidence: string[] }>,
    reconcile?: (context: CapabilityExecutionContext) => Promise<CapabilityReconciliation>,
  ) {
    this.store = new FileWorkflowStore(path.join(root, "workflow"));
    this.capability = {
      id: "agents-team.execute",
      version: "1",
      description: "Execute one locked task on its local or paired host under admission",
      input: {
        type: "object",
        properties: { taskId: { type: "string" } },
        required: ["taskId"],
        additionalProperties: false,
      },
      output: {
        type: "object",
        properties: {
          attemptId: { type: "string" },
          evidence: { type: "array", items: { type: "string" } },
        },
        required: ["attemptId", "evidence"],
        additionalProperties: false,
      },
      effects: ["local-execution", "paired-execution"],
      async execute(input, context) {
        try {
          assert(typeof input.taskId === "string", "task_missing");
          return await execute(input.taskId, context);
        } catch (error) {
          throw new SafeError(safeCode(error));
        }
      },
    };
    this.capabilities = [this.capability, ...(["agent", "code"] as const).map(kind => ({
      ...this.capability, id: "workflow.runtime." + kind, nodeType: kind,
      ...(kind === "agent" ? { input: { ...this.capability.input, properties: { ...this.capability.input.properties, prompt: { type: 'object' as const, properties: { template: { type: 'string' as const } }, required: ['template'], additionalProperties: false }, tools: { type: 'array' as const, items: { type: 'string' as const } } } } } : {}),
      ...(reconcile ? { recovery: "reconcile" as const, reconcile: (_input: unknown, context: CapabilityExecutionContext) => reconcile(context) } : {}),
    }))];
  }
  async plan(run: LockedRun): Promise<WorkflowPlan> {
    const yaml = stringify({
      name: `run-${run.id}`,
      version: "1",
      description: "Locked Workflow Runtime task DAG",
      input: {
        type: "object",
        properties: { runId: { type: "string" } },
        required: ["runId"],
        additionalProperties: false,
      },
      output: { type: "object" },
      outputs: {},
      nodes: run.contract.tasks.map((task) => ({
        name: task.id,
        type: task.execution ? "code" : "agent",
        ...(task.execution ? { function: "workflow.runtime.code" } : { runner: "workflow.runtime.agent", tools: [], prompt: { template: "Execute the locked task" } }),
        depends_on: task.dependsOn,
        inputs: { taskId: { value: task.id } },
        retry: {
          attempts: task.retries,
          backoff_ms: [100, 250, 500, 1000, 2000].slice(0, task.retries),
        },
      })),
    });
    return await compileWorkflowPlan(yaml, {
      registry: new WorkflowRegistry(this.store),
      capabilities: this.capabilities,
      policy: {
        allowedEffects: ["local-execution", "paired-execution"],
        maxNodes: 100,
        maxRetries: 5,
      },
    });
  }
  async execute(
    run: LockedRun,
    plan: WorkflowPlan,
    signal: AbortSignal,
    resume = false,
  ): Promise<void> {
    await executeWorkflowPlan({
      plan,
      capabilities: this.capabilities,
      store: this.store,
      runId: run.id,
      input: { runId: run.id },
      signal,
      maxConcurrency: 64,
      resume,
    });
  }
  async inspect(runId: string): Promise<WorkflowRunRecord | null> {
    const result = await this.store.read(`runs/${runId}`);
    return result ? (result.value as unknown as WorkflowRunRecord) : null;
  }
}

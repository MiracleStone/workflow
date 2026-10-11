import { WorkflowConflictError, type StoredWorkflowDocument, type WorkflowStore } from './planTypes';
import { cloneJson, contentHash, type JsonValue } from './values';

/** Useful in embedded hosts and tests; applications inject a durable adapter. */
export class MemoryWorkflowStore implements WorkflowStore {
  private readonly documents = new Map<string, StoredWorkflowDocument>();
  private readonly artifacts = new Map<string, string>();
  private readonly activeRuns = new Set<string>();

  async acquireRun(runId: string): Promise<() => void> {
    if (this.activeRuns.has(runId)) throw new WorkflowConflictError(`Run ${runId} is already executing`);
    this.activeRuns.add(runId);
    let released = false;
    return () => { if (!released) { released = true; this.activeRuns.delete(runId); } };
  }

  async read(key: string): Promise<StoredWorkflowDocument | null> {
    const value = this.documents.get(key);
    return value ? { revision: value.revision, value: cloneJson(value.value) } : null;
  }

  async compareAndSwap(key: string, expectedRevision: number | null, value: JsonValue): Promise<StoredWorkflowDocument> {
    if (expectedRevision !== null && (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0)) throw new Error('Invalid expected revision');
    const previous = this.documents.get(key);
    if ((previous?.revision ?? null) !== expectedRevision) throw new WorkflowConflictError(`Document ${key} changed`);
    const next = { revision: (expectedRevision ?? -1) + 1, value: cloneJson(value) };
    if (!Number.isSafeInteger(next.revision)) throw new Error('Workflow document revision overflow');
    this.documents.set(key, next);
    return { revision: next.revision, value: cloneJson(next.value) };
  }

  async putArtifact(text: string): Promise<string> {
    const ref = contentHash(text);
    this.artifacts.set(ref, text);
    return ref;
  }

  async getArtifact(ref: string): Promise<string> {
    const value = this.artifacts.get(ref);
    if (value === undefined || contentHash(value) !== ref) throw new Error(`Missing or corrupt artifact ${ref}`);
    return value;
  }
}

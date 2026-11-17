import type { LockedRun } from "./contracts.js";
import type { Attempt, Ledger } from "./ledger.js";
import { assert, canonical, hash } from "./util.js";

export interface ProjectionRow { kind: "run" | "task" | "attempt"; id: string; projectId: string; runId: string; data: Record<string, unknown> }
export interface ProjectionPage { protocol: 1; version: number; cursor: string | null; rows: (ProjectionRow & { version: number })[] }
export function summarizeRun(run: LockedRun): ProjectionRow {
  return { kind: "run", id: run.id, projectId: run.project.id, runId: run.id,
    data: { id: run.id, projectId: run.project.id, contractId: run.contract.id, revision: run.project.revision, sourceHash: run.sourceHash,
      createdAt: run.createdAt, taskCount: run.contract.tasks.length } };
}
export function summarizeTasks(run: LockedRun): ProjectionRow[] {
  return run.contract.tasks.map(task => ({ kind: "task", id: `${run.id}:${task.id}`, projectId: run.project.id, runId: run.id,
    data: { id: `${run.id}:${task.id}`, taskId: task.id, runId: run.id, role: task.role, worker: task.worker ?? "local", dependsOn: task.dependsOn } }));
}
export function summarizeAttempt(attempt: Attempt, run: LockedRun): ProjectionRow {
  return { kind: "attempt", id: attempt.id, projectId: run.project.id, runId: attempt.runId,
    data: { id: attempt.id, runId: attempt.runId, taskId: attempt.taskId, number: attempt.number, phase: attempt.phase, occupied: attempt.occupancy,
      turn: attempt.turn, cancelRequested: attempt.cancel,
      exitConfirmed: (!attempt.occupancy || attempt.phase === "delivering") && (attempt.remote ? attempt.remote.exitConfirmed === true && !!attempt.remote.proof : !!attempt.proof), worker: attempt.remote?.workerId ?? "local",
      createdAt: attempt.createdAt, startedAt: attempt.startedAt ?? null, completedAt: attempt.completedAt ?? null,
      result: attempt.result ? { code: attempt.result.code, evidence: attempt.result.evidence } : null,
      conversation: attempt.session && !attempt.session.ephemeral ? "source-recorded" : "unavailable", demand: attempt.demand } };
}
export function initializeProjection(ledger: Ledger): void {
  ledger.db.exec("CREATE TABLE IF NOT EXISTS projection_changes (seq INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT NOT NULL,id TEXT NOT NULL,project TEXT NOT NULL,run TEXT NOT NULL,digest TEXT NOT NULL,data TEXT NOT NULL); CREATE TABLE IF NOT EXISTS projection_heads (kind TEXT NOT NULL,id TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(kind,id)); CREATE INDEX IF NOT EXISTS projection_project_seq ON projection_changes(project,seq)");
}
export function recordProjection(ledger: Ledger, row: ProjectionRow): void {
  ledger.atomic(() => {
  const data = canonical(row), digest = hash(data);
  const old = ledger.db.prepare("SELECT digest FROM projection_heads WHERE kind=? AND id=?").get(row.kind, row.id) as { digest: string } | undefined;
  if (old?.digest === digest) return;
  ledger.db.prepare("INSERT INTO projection_changes(kind,id,project,run,digest,data) VALUES(?,?,?,?,?,?)").run(row.kind, row.id, row.projectId, row.runId, digest, data);
  ledger.db.prepare("INSERT INTO projection_heads VALUES(?,?,?) ON CONFLICT(kind,id) DO UPDATE SET digest=excluded.digest").run(row.kind, row.id, digest);
  });
}
export function projectionPage(ledger: Ledger, query: { cursor?: string; projectId?: string; limit?: number; since?: number }): ProjectionPage {
  const limit = query.limit ?? 40;
  assert(Number.isInteger(limit) && limit >= 1 && limit <= 50, "invalid_page_size");
  const version = Number((ledger.db.prepare("SELECT COALESCE(MAX(seq),0) AS n FROM projection_changes").get() as { n: number }).n);
  const filter = query.projectId ?? "";
  let after = query.since ?? 0, ceiling = version;
  assert(Number.isSafeInteger(after) && after >= 0 && after <= version, "invalid_projection_version");
  if (query.cursor) {
    assert(query.cursor.length < 1024, "invalid_projection_cursor");
    let cursor;
    try { cursor = JSON.parse(Buffer.from(query.cursor, "base64url").toString()); } catch { throw new Error("invalid_projection_cursor"); }
    assert(cursor.v === 1 && cursor.filter === filter && Number.isSafeInteger(cursor.after) && cursor.after >= 0 && Number.isSafeInteger(cursor.ceiling)
      && cursor.ceiling <= version && cursor.after <= cursor.ceiling, "invalid_projection_cursor");
    after = cursor.after; ceiling = cursor.ceiling;
  }
  const rows = ledger.db.prepare("SELECT seq,data FROM projection_changes WHERE seq>? AND seq<=? AND (?='' OR project=?) ORDER BY seq LIMIT ?").all(after, ceiling, filter, filter, limit + 1) as { seq: number; data: string }[];
  const selected = rows.slice(0, limit);
  assert(Buffer.byteLength(canonical(selected)) <= 128 * 1024, "projection_page_too_large");
  return { protocol: 1, version: ceiling, rows: selected.map(r => ({ ...JSON.parse(r.data) as ProjectionRow, version: r.seq })), cursor: rows.length > limit
    ? Buffer.from(canonical({ v: 1, filter, after: selected.at(-1)!.seq, ceiling })).toString("base64url") : null };
}

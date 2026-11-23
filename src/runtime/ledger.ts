import { DatabaseSync } from "node:sqlite";
import { mkdirSync } from "node:fs";
import path from "node:path";
import type { Demand, LockedRun, TeamConfig } from "./contracts.js";
import {
  decide,
  decideQuota,
  type Admission,
  type Commitment,
  type Observation,
  type Quota,
} from "./admission.js";
import { assert, canonical, hash, id, monotonicNow } from "./util.js";
import type { Birth, ExitProof } from "./process.js";
import type { NativeRpcDiagnostic } from "./codex.js";
import type { CodexTokenUsage } from "./codex-token-usage.js";
import type { VerifiedTurnProfile } from "./codex-turn-profile.js";
import { initializeProjection, recordProjection, summarizeRun, summarizeTasks, summarizeAttempt } from "./projection.js";

export interface Attempt {
  id: string;
  runId: string;
  nodePath: string;
  number: number;
  operationId: string;
  taskId: string;
  group: string;
  token: string;
  demand: Demand;
  phase:
    | "prepared"
    | "reserved"
    | "owned"
    | "delivering"
    | "completed"
    | "failed"
    | "cancelled"
    | "uncertain";
  occupancy: boolean;
  turn: boolean;
  waitingFor?: "thread-writer";
  born?: Birth;
  session?: {
    provider: "codex" | "pi" | "opencode" | "dsh";
    hostId: string;
    providerInstanceId: string;
    sourceId: string;
    threadId: string;
    ephemeral?: true;
    turnId?: string;
  };
  proof?: ExitProof;
  tokenUsage?: CodexTokenUsage;
  verifiedTurnProfile?: VerifiedTurnProfile;
  taskSessionTokenTotal?: CodexTokenUsage["total"];
  result?: { code: string; evidence: string[]; nativeRpc?: NativeRpcDiagnostic };
  cancel: boolean;
  createdAt: number;
  startedAt?: number;
  completedAt?: number;
  delivery?: { executionCompletedAt: number; deadline: number; inputArtifactsSha256: string };
  workspace?: string;
  remote?: {
    workerId: string;
    hostId: string;
    adapterHash: string;
    requestHash: string;
    requestFile: string;
    runId?: string;
    attemptId?: string;
    proof?: ExitProof;
    exitConfirmed?: boolean;
    delivered?: boolean;
    executionCompleted?: boolean;
  };
  inputArtifacts?: {
    task: string;
    obligation: string;
    destination: string;
    sha256: string;
    manifest: string;
  }[];
}
export interface Reader {
  kind?: "native" | "artifact-data" | "workspace-data";
  id: string;
  token: string;
  sourceAttemptId: string;
  group: string;
  demand: Demand;
  occupancy: boolean;
  createdAt: number;
  proof?: ExitProof;
}
export interface RunCancellation {
  requestId: string;
  requestedAt: number;
}
export type RunReceipt =
  | { state: "not-recorded"; requestId: string }
  | { state: "recorded"; requestId: string; runId: string; requestHash: string;
      identity: { projectId: string; revision: string; contractId: string }; cancellation?: RunCancellation };
export class Ledger {
  readonly db: DatabaseSync;
  closed = false;
  private savepoint = 0;
  private peerRunVersion = "";
  private peerRunsPresent = false;
  constructor(readonly root: string) {
    mkdirSync(root, { recursive: true });
    this.db = new DatabaseSync(path.join(root, "host.sqlite"));
    this.db.exec(
      "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY,request TEXT UNIQUE NOT NULL,hash TEXT NOT NULL,data TEXT NOT NULL); CREATE TABLE IF NOT EXISTS attempts (id TEXT PRIMARY KEY,run TEXT NOT NULL,node TEXT NOT NULL,number INTEGER NOT NULL,data TEXT NOT NULL,UNIQUE(run,node,number)); CREATE TABLE IF NOT EXISTS quotas (id TEXT PRIMARY KEY,data TEXT NOT NULL)",
    );
    this.db.exec(
      "CREATE TABLE IF NOT EXISTS readers (id TEXT PRIMARY KEY,data TEXT NOT NULL)",
    );
    initializeProjection(this);
    if (this.getMeta("projection-schema-version") !== 2) this.atomic(() => {
      const runs = new Map(this.runs().map(run => [run.id, run]));
      for (const run of runs.values()) { recordProjection(this, summarizeRun(run)); for (const task of summarizeTasks(run)) recordProjection(this, task); }
      for (const attempt of this.attempts()) { const run = runs.get(attempt.runId); if (run) recordProjection(this, summarizeAttempt(attempt, run)); }
      this.setMeta("projection-schema-version", 2);
    });
  }
  atomic<T>(action: () => T): T {
    const name = `ledger_${++this.savepoint}`;
    this.db.exec(`SAVEPOINT ${name}`);
    try { const result = action(); this.db.exec(`RELEASE ${name}`); return result; }
    catch (error) { this.db.exec(`ROLLBACK TO ${name}; RELEASE ${name}`); throw error; }
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    this.db.close();
  }
  getMeta(key: string): unknown {
    const row = this.db
      .prepare("SELECT value FROM metadata WHERE key=?")
      .get(key) as { value: string } | undefined;
    return row ? JSON.parse(row.value) : null;
  }
  setMeta(key: string, value: unknown) {
    this.db
      .prepare(
        "INSERT INTO metadata VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
      )
      .run(key, canonical(value));
  }
  runs(): LockedRun[] {
    return (
      this.db.prepare("SELECT data FROM runs").all() as { data: string }[]
    ).map((x) => JSON.parse(x.data) as LockedRun);
  }
  hasPeerRuns(): boolean {
    const revision = this.db.prepare("SELECT count(*) AS count, max(rowid) AS last FROM runs").get() as { count: number; last: number | null };
    const version = `${revision.count}:${revision.last}`;
    if (version !== this.peerRunVersion) {
      this.peerRunsPresent = Boolean(this.db.prepare("SELECT 1 FROM runs, json_each(runs.data, '$.contract.tasks') AS task WHERE json_array_length(task.value, '$.peers') > 0 LIMIT 1").get());
      this.peerRunVersion = version;
    }
    return this.peerRunsPresent;
  }
  latestTaskWorkspaceRun(workspaceId: string): string | undefined {
    const row = this.db.prepare("SELECT id FROM runs WHERE json_extract(data, '$.taskWorkspaceId')=? ORDER BY rowid DESC LIMIT 1")
      .get(workspaceId) as { id: string } | undefined;
    return row?.id;
  }
  run(runId: string): LockedRun {
    const row = this.db
      .prepare("SELECT data FROM runs WHERE id=?")
      .get(runId) as { data: string } | undefined;
    assert(row, "run_missing");
    return JSON.parse(row.data) as LockedRun;
  }
  runReceipt(requestId: string): RunReceipt {
    const row = this.db.prepare("SELECT id,hash,data FROM runs WHERE request=?").get(requestId) as
      { id: string; hash: string; data: string } | undefined;
    if (!row) return { state: "not-recorded", requestId };
    const run = JSON.parse(row.data) as LockedRun, cancellation = this.runCancellation(row.id);
    return { state: "recorded", requestId, runId: row.id, requestHash: row.hash,
      identity: { projectId: run.project.id, revision: run.project.revision, contractId: run.contract.id },
      ...(cancellation ? { cancellation } : {}) };
  }
  runCancellation(runId: string): RunCancellation | null {
    return this.getMeta(`run-cancellation:${runId}`) as RunCancellation | null;
  }
  cancelRun(runId: string, requestId: string): { cancellation: RunCancellation; replayed: boolean } {
    return this.atomic(() => {
      const key = `run-cancel-request:${requestId}`, digest = hash(canonical({ operation: "cancel-run", runId }));
      const previous = this.getMeta(key) as { digest: string } | null;
      if (previous) assert(previous.digest === digest, "request_content_mismatch");
      this.run(runId);
      const cancellation = this.runCancellation(runId) ?? { requestId, requestedAt: Date.now() };
      this.setMeta(key, { digest, runId, requestId });
      this.setMeta(`run-cancellation:${runId}`, cancellation);
      for (const attempt of this.attempts(runId)) {
        if (attempt.phase === "completed" && !attempt.occupancy) continue;
        attempt.cancel = true;
        this.put(attempt);
      }
      return { cancellation, replayed: !!previous };
    });
  }
  submit(request: string, run: LockedRun): LockedRun {
    return this.atomic(() => {
    const digest = hash(canonical({ ...run, id: "", createdAt: 0 }));
    const old = this.db
      .prepare("SELECT hash,data FROM runs WHERE request=?")
      .get(request) as { hash: string; data: string } | undefined;
    if (old) {
      assert(old.hash === digest, "request_content_mismatch");
      const stored = JSON.parse(old.data) as LockedRun;
      assert(!this.runCancellation(stored.id), "cancelled");
      recordProjection(this, summarizeRun(stored));
      for (const task of summarizeTasks(stored)) recordProjection(this, task);
      return stored;
    }
    this.db
      .prepare("INSERT INTO runs VALUES (?,?,?,?)")
      .run(run.id, request, digest, canonical(run));
    recordProjection(this, summarizeRun(run));
    for (const task of summarizeTasks(run)) recordProjection(this, task);
    return run;
    });
  }
  attempts(runId?: string): Attempt[] {
    const rows = runId
      ? this.db
          .prepare("SELECT data FROM attempts WHERE run=? ORDER BY number,id")
          .all(runId)
      : this.db.prepare("SELECT data FROM attempts ORDER BY number,id").all();
    return (rows as { data: string }[]).map(
      (x) => JSON.parse(x.data) as Attempt,
    );
  }
  attempt(attemptId: string): Attempt {
    const row = this.db
      .prepare("SELECT data FROM attempts WHERE id=?")
      .get(attemptId) as { data: string } | undefined;
    assert(row, "attempt_missing");
    return JSON.parse(row.data) as Attempt;
  }
  put(value: Attempt) {
    this.atomic(() => {
    if (this.runCancellation(value.runId) && value.phase !== "completed") value.cancel = true;
    this.db
      .prepare(
        "INSERT INTO attempts VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data",
      )
      .run(
        value.id,
        value.runId,
        value.nodePath,
        value.number,
        canonical(value),
      );
    const run = this.db.prepare("SELECT data FROM runs WHERE id=?").get(value.runId) as { data: string } | undefined;
    if (run) recordProjection(this, summarizeAttempt(value, JSON.parse(run.data) as LockedRun));
    });
  }
  recordTokenUsage(attemptId: string, usage: CodexTokenUsage, taskSession?: { total?: CodexTokenUsage["total"] }): boolean {
    return this.atomic(() => {
      const attempt = this.attempt(attemptId);
      if (attempt.phase !== "owned" || !attempt.occupancy || !attempt.turn || attempt.cancel || this.runCancellation(attempt.runId) ||
          attempt.session?.provider !== "codex" || attempt.session.threadId !== usage.threadId || attempt.session.turnId !== usage.turnId) return false;
      if (taskSession) {
        attempt.taskSessionTokenTotal = usage.total;
        if (taskSession.total) attempt.tokenUsage = { ...usage, total: taskSession.total };
      } else attempt.tokenUsage = usage;
      this.put(attempt);
      return true;
    });
  }
  prepare(
    input: Omit<
      Attempt,
      "id" | "token" | "phase" | "occupancy" | "turn" | "cancel" | "createdAt"
    >,
  ): Attempt {
    assert(!this.runCancellation(input.runId), "cancelled");
    const existing = this.attempts(input.runId).find(
      (a) => a.nodePath === input.nodePath && a.number === input.number,
    );
    if (existing) return existing;
    const value: Attempt = {
      ...input,
      id: id(),
      token: id(),
      phase: "prepared",
      occupancy: false,
      turn: false,
      cancel: false,
      createdAt: Date.now(),
    };
    this.put(value);
    return value;
  }
  quota(group: string): Quota {
    const row = this.db
      .prepare("SELECT data FROM quotas WHERE id=?")
      .get(group) as { data: string } | undefined;
    return row
      ? (JSON.parse(row.data) as Quota)
      : { kind: "ready", until: 0, started: 0, probe: null };
  }
  setQuota(group: string, value: Quota) {
    this.db
      .prepare(
        "INSERT INTO quotas VALUES (?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data",
      )
      .run(group, canonical(value));
  }
  retryQuota(group: string, config: TeamConfig, now = monotonicNow()): Quota {
    assert(Object.hasOwn(config.groups, group), "unknown_quota_group");
    this.db.exec("BEGIN IMMEDIATE");
    try {
      assert(
        !this.attempts().some(
          (attempt) =>
            attempt.group === group && attempt.occupancy && attempt.turn,
        ),
        "quota_group_active",
      );
      const previous = this.quota(group);
      assert(
        previous.kind === "blocked-auth" || previous.kind === "blocked-quota",
        "quota_group_not_blocked",
      );
      const next: Quota = {
        kind: "cooldown",
        until: now,
        started: now,
        elapsedMs: 0,
        probe: null,
      };
      this.setQuota(group, next);
      this.setMeta(`quota-reset:${group}`, {
        group,
        reason: previous.kind,
        mode: "single-probe",
        at: Date.now(),
      });
      this.db.exec("COMMIT");
      return next;
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
  }
  readers(): Reader[] {
    return (
      this.db.prepare("SELECT data FROM readers").all() as { data: string }[]
    ).map((r) => JSON.parse(r.data) as Reader);
  }
  putReader(reader: Reader) {
    this.db
      .prepare(
        "INSERT INTO readers VALUES (?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data",
      )
      .run(reader.id, canonical(reader));
  }
  reserveReader(
    source: Attempt,
    config: TeamConfig,
    observation: Observation,
    kind: "native" | "artifact-data" | "workspace-data" = "native",
  ): Reader {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      assert(this.getMeta("recovering") !== true, "recovery_uncertain");
      const current = this.attempt(source.id);
      assert(!this.runCancellation(current.runId), "cancelled");
      assert(this.getMeta("drain") !== true || kind !== "native" && current.occupancy && !current.cancel
        && (current.phase === "reserved" || current.phase === "owned" || current.phase === "delivering" && !!current.proof && !!current.delivery), "reader_draining");
      assert(
        this.readers().filter((r) => r.occupancy).length < 4,
        "reader_capacity",
      );
      const commitments: Commitment[] = [
        ...this.attempts()
          .filter((a) => a.occupancy && !a.remote)
          .map((a) => ({
            id: a.id,
            demand: a.phase === "delivering" ? { memoryBytes: 0, cpuUnits: 0, diskBytes: a.demand.diskBytes, exclusive: a.demand.exclusive } : a.demand,
            group: a.group,
            turn: false,
            uncertain: a.phase === "uncertain",
          })),
        ...this.readers()
          .filter((r) => r.occupancy)
          .map((r) => ({
            id: r.id,
            demand: r.demand,
            group: r.group,
            turn: false,
            uncertain: true,
          })),
      ];
      const demand = { memoryBytes: 512 * 1024 * 1024, cpuUnits: kind !== "native" ? 0.5 : 0.1, diskBytes: 64 * 1024 * 1024, exclusive: [] };
      const result = decide(
        config,
        demand,
        source.group,
        commitments,
        observation,
        { kind: "ready", until: 0, started: 0, probe: null },
        monotonicNow(),
      );
      assert(result.kind === "admitted", "reader_resources_unavailable");
      const reader: Reader = {
        kind,
        id: id(),
        token: id(),
        sourceAttemptId: source.id,
        group: source.group,
        demand,
        occupancy: true,
        createdAt: Date.now(),
      };
      this.putReader(reader);
      this.db.exec("COMMIT");
      return reader;
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
  }
  releaseReader(reader: Reader, proof: ExitProof) {
    assert(
      proof.token === reader.token &&
        proof.jobName === `Local\\AgentsTeam-${reader.token}` &&
        ["empty-job", "absent-job"].includes(proof.kind) &&
        Number.isFinite(Date.parse(proof.at)),
      "exit_proof_required",
    );
    reader.proof = proof;
    reader.occupancy = false;
    this.putReader(reader);
  }
  rebaseQuotas(config: TeamConfig, now = monotonicNow()) {
    for (const group of Object.keys(config.groups)) {
      const current = this.quota(group);
      if (current.kind === "cooldown" || current.kind === "probing") {
        this.setQuota(group, {
          ...current,
          kind: "blocked-quota",
          until: now,
          probe: null,
        });
      }
    }
  }
  feedback(
    group: string,
    kind: "ready" | "rate-limit" | "auth",
    config: TeamConfig,
    now = monotonicNow(),
    actor?: string,
  ) {
    const current = this.quota(group);
    const cap = config.groups[group]!;
    if (current.kind === "blocked-auth" && kind !== "auth") return;
    if (current.kind === "blocked-quota" && kind !== "auth") return;
    if (kind === "auth") {
      this.setQuota(group, { ...current, kind: "blocked-auth" });
      return;
    }
    if (kind === "ready") {
      if (
        actor &&
        current.kind !== "ready" &&
        !(current.kind === "probing" && current.probe === actor)
      )
        return;
      this.setQuota(group, {
        kind: "ready",
        until: 0,
        started: 0,
        probe: null,
      });
      return;
    }
    const elapsedMs =
      current.kind === "cooldown" || current.kind === "probing"
        ? (current.elapsedMs ?? 0) + Math.max(0, now - current.started)
        : 0;
    if (elapsedMs >= cap.maxCooldownMs) {
      this.setQuota(group, { ...current, kind: "blocked-quota" });
      return;
    }
    this.setQuota(group, {
      kind: "cooldown",
      until: Math.min(
        now + cap.maxCooldownMs - elapsedMs,
        Math.max(current.until, now + cap.cooldownMs),
      ),
      started: now,
      probe: null,
      elapsedMs,
    });
  }
  admit(
    attemptId: string,
    config: TeamConfig,
    observation: Observation,
    now = monotonicNow(),
  ): Admission {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const attempt = this.attempt(attemptId);
      assert(!attempt.cancel && !this.runCancellation(attempt.runId), "cancelled");
      if (attempt.occupancy) {
        this.db.exec("COMMIT");
        return { kind: "admitted" };
      }
      if (
        this.getMeta("drain") === true ||
        this.getMeta("recovering") === true
      ) {
        const reason = this.getMeta("drain") ? "drain" : "recovery";
        this.db.exec("COMMIT");
        return { kind: "waiting", reason };
      }
      const all = this.attempts();
      if (all.some(a => a.id !== attempt.id && a.occupancy && a.demand.exclusive.some(key => key.startsWith("asset:") && attempt.demand.exclusive.includes(key)))) {
        this.db.exec("COMMIT"); return { kind: "waiting", reason: "resources" };
      }
      if (
        all.some(
          (a) =>
            a.id !== attemptId &&
            a.runId === attempt.runId &&
            a.nodePath === attempt.nodePath &&
            a.occupancy,
        )
      ) {
        this.db.exec("COMMIT");
        return { kind: "waiting", reason: "recovery" };
      }
      const commitments: Commitment[] = [
        ...all
          .filter((a) => a.occupancy)
          .map((a) => ({
            id: a.id,
            demand: a.remote ? { memoryBytes: 0, cpuUnits: 0, diskBytes: 0, exclusive: [] }
              : a.phase === "delivering" ? { memoryBytes: 0, cpuUnits: 0, diskBytes: a.demand.diskBytes, exclusive: a.demand.exclusive } : a.demand,
            group: a.group,
            turn: a.turn,
            uncertain: a.phase === "uncertain",
          })),
        ...this.readers()
          .filter((r) => r.occupancy)
          .map((r) => ({
            id: r.id,
            demand: r.demand,
            group: r.group,
            turn: false,
            uncertain: true,
          })),
      ];
      const gate = this.quota(attempt.group);
      const result = attempt.remote ? decideQuota(config, attempt.group, commitments, gate, now) : decide(
        config,
        attempt.demand,
        attempt.group,
        commitments,
        observation,
        gate,
        now,
      );
      if (result.kind === "admitted") {
        attempt.occupancy = true;
        attempt.turn = true;
        attempt.phase = "reserved";
        this.put(attempt);
        if (gate.kind === "cooldown")
          this.setQuota(attempt.group, {
            ...gate,
            kind: "probing",
            probe: attempt.id,
          });
      }
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
  }
  beginDelivery(attemptId: string, proof: ExitProof, timeoutMs: number) {
    const attempt = this.attempt(attemptId);
    assert(!attempt.cancel && !this.runCancellation(attempt.runId), "cancelled");
    assert(!attempt.remote && attempt.occupancy && attempt.phase === "owned" && attempt.workspace
      && proof.token === attempt.token && proof.jobName === `Local\\AgentsTeam-${attempt.token}`
      && ["empty-job", "absent-job"].includes(proof.kind) && Number.isFinite(Date.parse(proof.at)), "exit_proof_required");
    attempt.proof = proof; attempt.turn = false; attempt.phase = "delivering";
    attempt.delivery = { executionCompletedAt: Date.now(), deadline: Date.now() + timeoutMs, inputArtifactsSha256: hash(canonical(attempt.inputArtifacts ?? [])) };
    this.put(attempt); return attempt;
  }
  release(attemptId: string, proof: ExitProof, config?: TeamConfig) {
    const attempt = this.attempt(attemptId);
    assert(!attempt.remote, "remote_exit_authority_required");
    assert(
      proof.token === attempt.token &&
        proof.jobName === `Local\\AgentsTeam-${attempt.token}` &&
        ["empty-job", "absent-job"].includes(proof.kind) &&
        Number.isFinite(Date.parse(proof.at)),
      "exit_proof_required",
    );
    attempt.proof = proof;
    attempt.occupancy = false;
    attempt.turn = false;
    delete attempt.waitingFor;
    this.put(attempt);
    const gate = this.quota(attempt.group);
    if (gate.kind === "probing" && gate.probe === attempt.id) {
      if (config) this.feedback(attempt.group, "rate-limit", config);
      else
        this.setQuota(attempt.group, {
          ...gate,
          kind: "cooldown",
          probe: null,
          until: monotonicNow() + Math.max(10, gate.until - gate.started),
        });
    }
  }
  releaseRemote(attemptId: string, config?: TeamConfig) {
    const attempt = this.attempt(attemptId);
    assert(attempt.remote?.exitConfirmed === true && attempt.remote.delivered === true, "remote_exit_authority_required");
    attempt.occupancy = false;
    attempt.turn = false;
    this.put(attempt);
    const gate = this.quota(attempt.group);
    if (gate.kind === "probing" && gate.probe === attempt.id && config) this.feedback(attempt.group, "rate-limit", config);
  }
}

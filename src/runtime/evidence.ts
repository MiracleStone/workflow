import { readFile, mkdir, open, stat, realpath } from "node:fs/promises";
import path from "node:path";
import { hostId } from "./local.js";
import {
  checkInputs,
  scopedPath,
  taskWorkspacePath,
  type LockedRun,
  type Task,
  type Obligation,
} from "./contracts.js";
import type { Attempt } from "./ledger.js";
import type { ExternalArtifact, ArtifactJobResult } from "./artifact-worker.js";
import type { LanArtifactConnection } from "./lan-artifacts.js";
import { artifactScope, verifyArtifactReceipt } from "./artifact-protocol.js";
import {
  assert,
  atomicJson,
  canonical,
  hash,
  json,
  SafeError,
} from "./util.js";
export interface Artifact {
  obligationId: string;
  sha256: string;
  bytes: number;
  file: string;
  sourceHash: string;
  attemptId: string;
  checker: string;
  independent: boolean;
  acceptance: { sha256?: string; containsSha256?: string };
  verified: boolean;
  external?: ExternalArtifact;
}
export interface Manifest {
  runId: string;
  taskId: string;
  attemptId: string;
  sourceHash: string;
  adapterHash: string;
  inputArtifactsSha256: string;
  checker: ExternalChecker;
  artifacts: Artifact[];
  missing: string[];
}
export interface ExternalChecker {
  kind: "external-deterministic";
  domain: "agents-team-file-v1";
  id: string;
  hostId: string;
  adapterHash: string;
}
export interface EvidenceAuthority {
  runId: string;
  attemptId: string;
  hostId: string;
  adapterHash: string;
  inputArtifactsSha256: string;
  artifactRunId?: string;
  artifactAttemptId?: string;
}
export function verifyExternalArtifact(artifact: Artifact, connection: LanArtifactConnection, run: LockedRun, manifest: Manifest, authority?: EvidenceAuthority): void {
  assert(artifact.external, "artifact_external_missing");
  const scope = artifactScope(artifact.external.scope);
  verifyArtifactReceipt(artifact.external.receipt, connection.receiptPublicKey, scope);
  assert(scope.backendId === connection.backendId && scope.teamId === run.artifactBinding?.teamId && scope.projectId === run.project.id
    && scope.runId === (authority?.artifactRunId ?? run.id) && scope.attemptId === (authority?.artifactAttemptId ?? manifest.attemptId)
    && scope.sha256 === artifact.sha256 && scope.bytes === artifact.bytes, "artifact_external_scope_rejected");
}
function externalChecker(adapterHash: string, checkerHostId = hostId): ExternalChecker {
  const identity = {
    kind: "external-deterministic" as const,
    domain: "agents-team-file-v1" as const,
    hostId: checkerHostId,
    adapterHash,
  };
  return { ...identity, id: `external:${hash(canonical(identity))}` };
}
function validateChecker(
  value: unknown,
  run: LockedRun,
  producer: string,
  authority?: EvidenceAuthority,
): asserts value is ExternalChecker {
  assert(
    value && typeof value === "object" && !Array.isArray(value),
    "independent_checker_missing",
  );
  const checker = value as Record<string, unknown>,
    expected = externalChecker(authority?.adapterHash ?? run.adapterHash, authority?.hostId ?? hostId);
  assert(
    checker.kind === expected.kind &&
      checker.domain === expected.domain &&
      checker.hostId === expected.hostId &&
      checker.adapterHash === expected.adapterHash &&
      checker.id === expected.id &&
      checker.id !== producer,
    "independent_checker_mismatch",
  );
}
export async function resolveArtifact(
  root: string,
  run: LockedRun,
  taskId: string,
  obligationId: string,
  refs: string[],
  authorities: Record<string, EvidenceAuthority> = {},
  externalConnection?: LanArtifactConnection,
): Promise<{ data?: Buffer; external?: ExternalArtifact; sha256: string; bytes: number; manifest: string }> {
  for (const ref of refs) {
    assert(/^[a-f0-9]{64}$/.test(ref), "manifest_ref_invalid");
    const manifest = await json<Manifest>(
      path.join(root, "evidence", "manifests", `${ref}.json`),
    );
    const authority = authorities[ref];
    assert(
      hash(canonical(manifest)) === ref &&
        manifest.runId === (authority?.runId ?? run.id) &&
        manifest.sourceHash === run.sourceHash &&
        manifest.taskId === taskId,
      "artifact_source_mismatch",
    );
    assert(manifest.adapterHash === (authority?.adapterHash ?? run.adapterHash) && (!authority || manifest.attemptId === authority.attemptId), "artifact_authority_mismatch");
    validateChecker(manifest.checker, run, manifest.attemptId, authority);
    const artifact = manifest.artifacts.find(
      (a) => a.obligationId === obligationId,
    );
    if (!artifact) continue;
    const obligation = run.contract.tasks.find(task => task.id === taskId)?.evidence.find(item => item.id === obligationId);
    assert(obligation && artifact.attemptId === manifest.attemptId && artifact.sourceHash === run.sourceHash && artifact.file === obligation.file
      && artifact.verified && artifact.checker === manifest.checker.id && (!obligation.independent || artifact.independent)
      && canonical(artifact.acceptance) === canonical({ ...(obligation.sha256 ? { sha256: obligation.sha256 } : {}),
        ...(obligation.contains ? { containsSha256: hash(obligation.contains) } : {}) }), "artifact_external_unverified");
    assert(/^[a-f0-9]{64}$/.test(artifact.sha256), "artifact_hash_invalid");
    if (artifact.external) {
      assert(externalConnection && artifact.verified, "artifact_external_unverified");
      verifyExternalArtifact(artifact, externalConnection, run, manifest, authority);
      return { external: artifact.external, sha256: artifact.sha256, bytes: artifact.bytes, manifest: ref };
    }
    const data = await readFile(
      path.join(root, "evidence", "objects", artifact.sha256),
    );
    assert(
      hash(data) === artifact.sha256 && data.length === artifact.bytes,
      "artifact_corrupt",
    );
    return { data, sha256: artifact.sha256, bytes: data.length, manifest: ref };
  }
  throw new SafeError("artifact_missing");
}
export async function collectEvidence(
  root: string,
  run: LockedRun,
  task: Task,
  attemptId: string,
  inputArtifacts: unknown = [],
  upload?: (obligation: Obligation, file: string) => Promise<ArtifactJobResult>,
): Promise<string> {
  const manifest: Manifest = {
    runId: run.id,
    taskId: task.id,
    attemptId,
    sourceHash: run.sourceHash,
    adapterHash: run.adapterHash,
    inputArtifactsSha256: hash(canonical(inputArtifacts)),
    checker: externalChecker(run.adapterHash),
    artifacts: [],
    missing: [],
  };
  for (const obligation of task.evidence) {
    let uploading = false;
    try {
      const file = await scopedPath(task.cwd, obligation.file);
      if (upload) {
        uploading = true;
        const result = await upload(obligation, file);
        manifest.artifacts.push({ obligationId: obligation.id, sha256: result.sha256, bytes: result.bytes,
          file: obligation.file, sourceHash: run.sourceHash, attemptId, checker: manifest.checker.id,
          independent: obligation.independent, acceptance: { ...(obligation.sha256 ? { sha256: obligation.sha256 } : {}),
            ...(obligation.contains ? { containsSha256: hash(obligation.contains) } : {}) }, verified: result.verified, external: result.external });
        if (!result.verified) manifest.missing.push(obligation.id);
        continue;
      }
      const before = await stat(file);
      assert(
        before.isFile() && before.size <= 32 * 1024 * 1024,
        "evidence_size_limit",
      );
      const data = await readFile(file);
      const after = await stat(file);
      assert(
        before.size === after.size && before.mtimeMs === after.mtimeMs,
        "evidence_changed",
      );
      const sha256 = hash(data);
      const destination = path.join(root, "evidence", "objects", sha256);
      await mkdir(path.dirname(destination), { recursive: true });
      try {
        const stream = await open(destination, "wx");
        try {
          await stream.writeFile(data);
          await stream.sync();
        } finally {
          await stream.close();
        }
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
        assert(
          hash(await readFile(destination)) === sha256,
          "evidence_object_corrupt",
        );
      }
      const checked =
        !!(obligation.sha256 || obligation.contains) &&
        (!obligation.sha256 || obligation.sha256 === sha256) &&
        (!obligation.contains ||
          data.toString("utf8").includes(obligation.contains));
      manifest.artifacts.push({
        obligationId: obligation.id,
        sha256,
        bytes: data.length,
        file: obligation.file,
        sourceHash: run.sourceHash,
        attemptId,
        checker: manifest.checker.id,
        independent: obligation.independent,
        acceptance: {
          ...(obligation.sha256 ? { sha256: obligation.sha256 } : {}),
          ...(obligation.contains
            ? { containsSha256: hash(obligation.contains) }
            : {}),
        },
        verified: checked,
      });
      if (!checked) manifest.missing.push(obligation.id);
    } catch (error) {
      if (uploading) throw error;
      manifest.missing.push(obligation.id);
    }
  }
  const digest = hash(canonical(manifest));
  await atomicJson(
    path.join(root, "evidence", "manifests", `${digest}.json`),
    manifest,
  );
  return digest;
}
type TaskWorkspaceEvidence = { workspaceRoot: string; attempt?: Attempt };

function verifyTaskWorkspaceInputs(run: LockedRun, refs: string[], evidence?: TaskWorkspaceEvidence): string {
  assert(run.taskWorkspaceId !== undefined && evidence, "task_workspace_evidence_missing");
  const workspace = taskWorkspacePath(evidence.workspaceRoot, run.taskWorkspaceId);
  const task = run.contract.tasks[0];
  assert(run.contract.tasks.length === 1 && task && run.project.root === workspace && task.cwd === workspace
    && (!task.worker || task.worker === "local") && !task.inputArtifacts.length && !run.workspaceRecipeHash && !run.artifactBinding,
    "task_workspace_evidence_scope");
  assert(/^[a-f0-9]{64}$/.test(run.inputHashes[task.promptFile] ?? "")
    && Object.entries(run.inputHashes).every(([file, digest]) => {
      const relative = path.relative(workspace, file);
      return path.isAbsolute(file) && !!relative && relative !== ".." && !relative.startsWith(`..${path.sep}`)
        && !path.isAbsolute(relative) && /^[a-f0-9]{64}$/.test(digest);
    })
    && run.sourceHash === hash(canonical({ revision: run.project.revision, inputHashes: run.inputHashes, workspaceRecipeHash: undefined })),
    "task_workspace_inputs_invalid");

  // A completed local delivery can only come from an attempt that passed in-place input verification and native exit reconciliation.
  const attempt = evidence.attempt;
  assert(attempt && attempt.runId === run.id && attempt.taskId === task.id && attempt.workspace === workspace
    && attempt.phase === "completed" && !attempt.occupancy && !attempt.turn && !attempt.cancel && !attempt.remote
    && !attempt.inputArtifacts?.length && attempt.delivery?.inputArtifactsSha256 === hash(canonical([]))
    && attempt.proof?.token === attempt.token && attempt.proof.jobName === `Local\\AgentsTeam-${attempt.token}`
    && ["empty-job", "absent-job"].includes(attempt.proof.kind) && Number.isFinite(Date.parse(attempt.proof.at))
    && attempt.result?.code === "success" && refs.length > 0
    && canonical(attempt.result.evidence) === canonical(refs), "task_workspace_delivery_unproven");
  return attempt.id;
}

export async function verifyEvidence(
  root: string,
  run: LockedRun,
  refs: string[],
  expectedInputHashes: Record<string, string>,
  authorities: Record<string, EvidenceAuthority> = {},
  externalConnection?: LanArtifactConnection,
  taskWorkspaceEvidence?: TaskWorkspaceEvidence,
): Promise<{
  kind: "verified" | "unverified";
  missing: string[];
  manifests: string[];
}> {
  const missing: string[] = [];
  let sharedAttempt: string | undefined;
  try {
    if (run.taskWorkspaceId === undefined) await checkInputs(run);
    else sharedAttempt = verifyTaskWorkspaceInputs(run, refs, taskWorkspaceEvidence);
  } catch {
    missing.push("locked-inputs");
  }
  const covered = new Set<string>();
  for (const ref of refs) {
    try {
      assert(/^[a-f0-9]{64}$/.test(ref), "manifest_ref_invalid");
      const manifest = await json<Manifest>(
        path.join(root, "evidence", "manifests", `${ref}.json`),
      );
      const authority = authorities[ref];
      assert(
        hash(canonical(manifest)) === ref &&
          manifest.runId === (authority?.runId ?? run.id) &&
          manifest.sourceHash === run.sourceHash &&
          manifest.adapterHash === (authority?.adapterHash ?? run.adapterHash) &&
          (!authority || manifest.attemptId === authority.attemptId) &&
          (run.taskWorkspaceId === undefined || manifest.attemptId === sharedAttempt),
        "evidence_identity_mismatch",
      );
      const task = run.contract.tasks.find((t) => t.id === manifest.taskId);
      assert(task, "evidence_task_missing");
      validateChecker(manifest.checker, run, manifest.attemptId, authority);
      assert(
        (authority?.inputArtifactsSha256 ?? expectedInputHashes[manifest.attemptId]) ===
          manifest.inputArtifactsSha256,
        "evidence_input_mismatch",
      );
      for (const artifact of manifest.artifacts) {
        assert(/^[a-f0-9]{64}$/.test(artifact.sha256), "artifact_hash_invalid");
        const obligation = task.evidence.find(
          (o) => o.id === artifact.obligationId,
        );
        assert(obligation, "obligation_missing");
        assert(
          artifact.attemptId === manifest.attemptId &&
            artifact.sourceHash === run.sourceHash &&
            artifact.file === obligation.file,
          "evidence_artifact_identity_mismatch",
        );
        if (obligation.independent)
          assert(
            artifact.independent === true &&
              artifact.checker === manifest.checker.id &&
              artifact.checker !== manifest.attemptId,
            "independent_checker_mismatch",
          );
        if (artifact.external) {
          assert(externalConnection, "artifact_backend_required");
          verifyExternalArtifact(artifact, externalConnection, run, manifest, authority);
          assert(artifact.verified && artifact.checker === manifest.checker.id
            && canonical(artifact.acceptance) === canonical({ ...(obligation.sha256 ? { sha256: obligation.sha256 } : {}),
              ...(obligation.contains ? { containsSha256: hash(obligation.contains) } : {}) })
            && !!(obligation.sha256 || obligation.contains) && (!obligation.sha256 || obligation.sha256 === artifact.sha256), "artifact_external_unverified");
          covered.add(`${task.id}/${obligation.id}`); continue;
        }
        const data = await readFile(
          path.join(root, "evidence", "objects", artifact.sha256),
        );
        const good =
          hash(data) === artifact.sha256 &&
          data.length === artifact.bytes &&
          (!obligation.sha256 || obligation.sha256 === artifact.sha256) &&
          (!obligation.contains ||
            data.toString("utf8").includes(obligation.contains)) &&
          !!(obligation.sha256 || obligation.contains);
        if (good) covered.add(`${task.id}/${obligation.id}`);
      }
    } catch {
      missing.push(`manifest:${ref}`);
    }
  }
  for (const task of run.contract.tasks)
    for (const obligation of task.evidence)
      if (!covered.has(`${task.id}/${obligation.id}`))
        missing.push(`${task.id}/${obligation.id}`);
  if (run.contract.tasks.every((t) => t.evidence.length === 0))
    missing.push("acceptance-obligations");
  return {
    kind: missing.length ? "unverified" : "verified",
    missing,
    manifests: refs,
  };
}

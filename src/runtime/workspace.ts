import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdir, readFile, open, lstat } from "node:fs/promises";
import { hashArtifactFile, assertArtifactPath } from "./lan-store.js";
import path from "node:path";
import type { LockedRun, Task } from "./contracts.js";
import { scopedPath, checkInputs, taskWorkspacePath } from "./contracts.js";
import { assert, hash } from "./util.js";

export async function prepareWorkspace(
  run: LockedRun,
  task: Task,
  target: string,
  options: { allowExisting?: boolean; initialBytes?: number; unbounded?: boolean; workspaceRoot?: string } = {},
): Promise<number> {
  if (run.taskWorkspaceId !== undefined) {
    assert(options.workspaceRoot !== undefined && target === taskWorkspacePath(options.workspaceRoot, run.taskWorkspaceId)
      && run.project.root === target && task.cwd === target, "task_workspace_root_mismatch");
    await assertArtifactPath(target, "directory");
    let bytes = 0;
    for (const [file, expected] of Object.entries(run.inputHashes)) {
      await scopedPath(target, file);
      await assertArtifactPath(file, "file");
      const input = await hashArtifactFile(file);
      assert(input.sha256 === expected, "locked_input_changed");
      bytes += input.bytes;
      assert(options.unbounded || bytes <= task.demand.diskBytes, "workspace_budget_exceeded");
    }
    return bytes;
  }
  await checkInputs(run);
  await mkdir(target, { recursive: true });
  let copied = options.initialBytes ?? 0;
  for (const [source, expected] of Object.entries(run.inputHashes)) {
    const relative = path.relative(task.cwd, source);
    if (
      relative === ".." ||
      relative.startsWith(`..${path.sep}`) ||
      path.isAbsolute(relative) ||
      !relative
    )
      continue;
    await scopedPath(run.project.root, source);
    const data = options.unbounded ? undefined : await readFile(source);
    if (data) assert(hash(data) === expected, "locked_input_changed");
    const destination = path.join(target, relative);
    if (options.allowExisting) {
      const existing = await lstat(destination).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return; throw error; });
      if (existing) {
        await assertArtifactPath(destination, "file");
        assert((await hashArtifactFile(destination)).sha256 === expected, "workspace_commit_input_mismatch"); continue;
      }
    }
    if (data) {
      copied += data.length;
      assert(copied <= task.demand.diskBytes, "workspace_budget_exceeded");
    }
    await mkdir(path.dirname(destination), { recursive: true });
    const stream = await open(destination, "wx");
    try {
      if (data) {
        await stream.writeFile(data);
      } else {
        const digest = createHash("sha256");
        async function* input() {
          for await (const bytes of createReadStream(source)) {
            copied += bytes.length;
            digest.update(bytes);
            yield bytes;
          }
        }
        await stream.writeFile(input());
        assert(digest.digest("hex") === expected, "locked_input_changed");
      }
      await stream.sync();
    } finally {
      await stream.close();
    }
  }
  return copied;
}

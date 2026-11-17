import { createInterface } from "node:readline";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdir, readdir, lstat, readFile, open, rename } from "node:fs/promises";
import { pipeline } from "node:stream/promises";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import path from "node:path";
import type { WorkspacePolicy, GitWorkspaceRecipe } from "./workspace-policy.js";
import { workspaceRecipeHash } from "./workspace-policy.js";
import { assertArtifactPath, hashArtifactFile } from "./lan-store.js";
import { assert, atomicJson, canonical, hash, safeCode } from "./util.js";
import { pathToFileURL } from "node:url";

export interface WorkspaceJob {
  policy: WorkspacePolicy; recipe: GitWorkspaceRecipe; revision: string; target: string; maximumBytes: number; hooks: string; resultFile: string;
}
export async function performWorkspaceJob(job: WorkspaceJob): Promise<{ bytes: number; files: number; revision: string; recipeHash: string; contentHash: string; lfsBytes: number }> {
  assert(/^[a-f0-9]{40}(?:[a-f0-9]{24})?$/.test(job.revision) && path.isAbsolute(job.target) && Number.isSafeInteger(job.maximumBytes) && job.maximumBytes > 0, "workspace_job_invalid");
  assert((await hashArtifactFile(job.policy.gitExecutable)).sha256 === job.policy.gitSha256, "workspace_tool_changed");
  await assertArtifactPath(job.recipe.root, "directory"); await mkdir(job.hooks, { recursive: true }); await assertArtifactPath(job.hooks, "directory");
  const env = { ...Object.fromEntries(["SystemRoot", "WINDIR", "TEMP", "TMP"].filter(key => process.env[key]).map(key => [key, process.env[key]!])),
    PATH: path.dirname(job.policy.gitExecutable), GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: process.platform === "win32" ? "NUL" : "/dev/null",
    GIT_TERMINAL_PROMPT: "0", GIT_LFS_SKIP_SMUDGE: "1", GIT_NO_LAZY_FETCH: "1" };
  const options = ["-c", "core.hooksPath=" + job.hooks, "-c", "core.fsmonitor=false", "-c", "submodule.recurse=false", "-c", "protocol.allow=never",
    "-c", "filter.lfs.process=", "-c", "filter.lfs.smudge=", "-c", "filter.lfs.required=false", "-c", "core.symlinks=false"];
  function git(cwd: string, args: string[], input?: string): string {
    try { return execFileSync(job.policy.gitExecutable, [...options, "-C", cwd, ...args], { env, encoding: "utf8", windowsHide: true, timeout: 120_000,
      maxBuffer: 16 * 1024 * 1024, ...(input === undefined ? {} : { input }), stdio: ["pipe", "pipe", "pipe"] }); }
    catch { throw new Error("workspace_git_failed"); }
  }
  assert(git(job.recipe.root, ["rev-parse", "--is-bare-repository"]).trim() === "true", "workspace_dedicated_bare_repository_required");
  assert(git(job.recipe.root, ["rev-parse", "--verify", job.revision + "^{commit}"]).trim() === job.revision, "workspace_revision_unavailable");
  const tree = git(job.recipe.root, ["ls-tree", "-rlz", "--full-tree", job.revision]).split("\0").filter(Boolean);
  assert(tree.length <= 100_000 && tree.every(row => /^100(?:644|755) blob [a-f0-9]+ +[0-9]+\t/.test(row)), "workspace_special_entry_rejected");
  let filters = "";
  try { filters = execFileSync(job.policy.gitExecutable, [...options, "-C", job.recipe.root, "config", "--includes", "--get-regexp", "^filter\\."],
    { env, encoding: "utf8", windowsHide: true, timeout: 10_000, maxBuffer: 64 * 1024, stdio: ["ignore", "pipe", "pipe"] }); }
  catch (error) { assert((error as { status?: number }).status === 1, "workspace_config_unavailable"); }
  assert(filters.split(/\r?\n/).filter(Boolean).every(row => /^filter\.lfs\.(?:clean|smudge|process|required)\s/.test(row)), "workspace_filter_forbidden");
  const names = new Set<string>(); let estimated = 0;
  for (const row of tree) {
    const match = /^100(?:644|755) blob ([a-f0-9]+) +([0-9]+)\t(.+)$/.exec(row); assert(match, "workspace_special_entry_rejected");
    const name = match[3]!, lower = name.toLowerCase();
    assert(!names.has(lower) && !/[\\\r\n]/.test(name), "workspace_path_collision"); names.add(lower);
    const parent = path.posix.dirname(name);
    if (job.recipe.sparseDirectories.length && parent !== "." && !job.recipe.sparseDirectories.some(value => parent === value || parent.startsWith(value + "/") || value.startsWith(parent + "/"))) continue;
    let size = Number(match[2]);
    if (size < 1024) {
      const text = git(job.recipe.root, ["show", job.revision + ":" + name]);
      const pointer = /^version https:\/\/git-lfs\.github\.com\/spec\/v1\noid sha256:([a-f0-9]{64})\nsize ([0-9]+)\n?$/.exec(text.replaceAll("\r\n", "\n"));
      if (pointer) { assert(job.recipe.lfs === "local-only", "workspace_lfs_required"); size = Number(pointer[2]); }
    }
    estimated += size; assert(Number.isSafeInteger(estimated) && estimated <= job.maximumBytes, "workspace_budget_exceeded");
  }
  const previous = await lstat(job.target).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return; throw error; });
  assert(!previous || previous.isDirectory() && !(await readdir(job.target)).length, "workspace_target_not_empty");
  await assertArtifactPath(path.dirname(job.target), "directory");
  git(job.recipe.root, ["worktree", "add", "--detach", "--no-checkout", job.target, job.revision]);
  if (job.recipe.sparseDirectories.length) git(job.target, ["sparse-checkout", "set", "--cone", "--stdin"], job.recipe.sparseDirectories.join("\n") + "\n");
  git(job.target, ["checkout", "--detach", job.revision]);
  const common = path.resolve(job.target, git(job.target, ["rev-parse", "--git-common-dir"]).trim()); await assertArtifactPath(common, "directory");
  const digest = createHash("sha256"); let bytes = 0, files = 0, lfsBytes = 0;
  async function scan(directory: string): Promise<void> {
    for (const entry of (await readdir(directory, { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name))) {
      if (directory === job.target && entry.name === ".git") continue;
      const file = path.join(directory, entry.name); await assertArtifactPath(file, entry.isDirectory() ? "directory" : "file");
      if (entry.isDirectory()) { await scan(file); continue; }
      let info = await lstat(file);
      if (info.size < 1024) {
        const pointer = (await readFile(file)).toString(), match = /^version https:\/\/git-lfs\.github\.com\/spec\/v1\noid sha256:([a-f0-9]{64})\nsize ([0-9]+)\n?$/.exec(pointer.replaceAll("\r\n", "\n"));
        if (match) {
          assert(job.recipe.lfs === "local-only", "workspace_lfs_required");
          const size = Number(match[2]); assert(Number.isSafeInteger(size) && size > 0 && bytes + size <= job.maximumBytes, "workspace_budget_exceeded");
          const object = path.join(common, "lfs", "objects", match[1]!.slice(0, 2), match[1]!.slice(2, 4), match[1]!);
          await assertArtifactPath(object, "file"); const checked = await hashArtifactFile(object);
          assert(checked.bytes === size && checked.sha256 === match[1], "workspace_lfs_corrupt");
          const temporary = file + ".agents-team-lfs";
          await pipeline(createReadStream(object), createWriteStream(temporary, { flags: "wx" }));
          const handle = await open(temporary, "r+"); try { await handle.sync(); } finally { await handle.close(); }
          const copied = await hashArtifactFile(temporary); assert(copied.sha256 === match[1] && copied.bytes === size, "workspace_lfs_corrupt");
          await rename(temporary, file); lfsBytes += size; info = await lstat(file);
        }
      }
      bytes += info.size; assert(bytes <= job.maximumBytes && ++files <= 100_000, "workspace_budget_exceeded");
      const checked = await hashArtifactFile(file); digest.update(canonical({ file: path.relative(job.target, file).replaceAll("\\", "/"), ...checked }));
    }
  }
  await scan(job.target);
  const result = { bytes, files, revision: job.revision, recipeHash: workspaceRecipeHash(job.recipe), contentHash: digest.digest("hex"), lfsBytes };
  await atomicJson(job.resultFile, result); return result;
}
async function main() {
  const lines = createInterface({ input: process.stdin });
  for await (const line of lines) {
    assert(Buffer.byteLength(line) <= 64 * 1024, "workspace_job_invalid"); const input = JSON.parse(line) as { id: string; job: WorkspaceJob };
    try { const result = await performWorkspaceJob(input.job); process.stdout.write(canonical({ id: input.id, result }) + "\n"); }
    catch (error) { process.stdout.write(canonical({ id: input.id, error: safeCode(error) }) + "\n"); process.exitCode = 1; }
    lines.close(); break;
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) await main();

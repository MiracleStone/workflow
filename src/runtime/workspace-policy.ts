import path from "node:path";
import { readFile, lstat, realpath } from "node:fs/promises";
import type { TeamConfig } from "./contracts.js";
import { assertArtifactPath, hashArtifactFile } from "./lan-store.js";
import { assert, canonical, hash } from "./util.js";
export interface GitWorkspaceRecipe {
  root: string;
  sparseDirectories: string[];
  lfs: "disabled" | "local-only";
  fingerprint: { engine: string; dependenciesSha256: string; platform: string; configurationSha256: string };
}
export interface WorkspacePolicy {
  protocol: "agents-team-git-workspace-v1";
  gitExecutable: string;
  gitSha256: string;
  repositories: Record<string, GitWorkspaceRecipe>;
}
export const workspaceRecipeHash = (recipe: GitWorkspaceRecipe) => hash(canonical({ ...recipe, root: undefined }));
export async function loadWorkspacePolicy(config: TeamConfig): Promise<{ policy: WorkspacePolicy; binding: string } | undefined> {
  if (!config.workspacePolicyFile) return;
  const relative = path.relative(config.workspaceRoot, config.workspacePolicyFile);
  assert(path.isAbsolute(config.workspacePolicyFile) && (relative === ".." || relative.startsWith(".." + path.sep) || path.isAbsolute(relative)), "workspace_policy_in_workspace");
  await assertArtifactPath(config.workspacePolicyFile, "file"); const data = await readFile(config.workspacePolicyFile);
  assert(data.length <= 64 * 1024, "workspace_policy_invalid"); const policy = JSON.parse(data.toString()) as WorkspacePolicy;
  assert(policy.protocol === "agents-team-git-workspace-v1" && Object.keys(policy).sort().join() === "gitExecutable,gitSha256,protocol,repositories"
    && path.isAbsolute(policy.gitExecutable) && /^[a-f0-9]{64}$/.test(policy.gitSha256)
    && policy.repositories && Object.keys(policy.repositories).length <= 64, "workspace_policy_invalid");
  await assertArtifactPath(path.dirname(policy.gitExecutable), "directory");
  const tool = await lstat(policy.gitExecutable);
  assert(tool.isFile() && !tool.isSymbolicLink() && (await realpath(policy.gitExecutable)).toLowerCase() === path.resolve(policy.gitExecutable).toLowerCase(), "workspace_tool_invalid");
  assert((await hashArtifactFile(policy.gitExecutable)).sha256 === policy.gitSha256, "workspace_tool_changed");
  for (const [id, recipe] of Object.entries(policy.repositories)) {
    assert(/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,100}$/.test(id) && Object.keys(recipe).sort().join() === "fingerprint,lfs,root,sparseDirectories"
      && path.isAbsolute(recipe.root) && ["disabled", "local-only"].includes(recipe.lfs)
      && Array.isArray(recipe.sparseDirectories) && recipe.sparseDirectories.length <= 64
      && recipe.sparseDirectories.every(value => /^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,255}$/.test(value)
        && !value.split("/").some(part => !part || part === "." || part === "..")), "workspace_policy_invalid");
    await assertArtifactPath(recipe.root, "directory");
    const relative = path.relative(config.workspaceRoot, recipe.root);
    assert(relative === ".." || relative.startsWith(".." + path.sep) || path.isAbsolute(relative), "workspace_repository_in_workspace");
    const fp = recipe.fingerprint;
    assert(fp && Object.keys(fp).sort().join() === "configurationSha256,dependenciesSha256,engine,platform"
      && /^[a-f0-9]{64}$/.test(fp.dependenciesSha256) && /^[a-f0-9]{64}$/.test(fp.configurationSha256)
      && typeof fp.engine === "string" && fp.engine.length > 0 && fp.engine.length <= 256
      && typeof fp.platform === "string" && fp.platform.length > 0 && fp.platform.length <= 100, "workspace_fingerprint_invalid");
  }
  return { policy, binding: hash(data) };
}

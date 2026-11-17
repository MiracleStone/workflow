import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
const project = fileURLToPath(
  new URL("../native/Supervisor.csproj", import.meta.url),
);
const result = spawnSync(
  "dotnet",
  ["build", project, "-c", "Release", "--nologo", "-v", "quiet"],
  { stdio: "inherit", windowsHide: true },
);
process.exit(result.status ?? 1);

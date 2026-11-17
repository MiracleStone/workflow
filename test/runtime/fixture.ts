import { mkdir } from "node:fs/promises";
import path from "node:path";
import { atomicJson, id } from "../../src/runtime/util.js";
export async function fixture(purpose: string): Promise<string> {
  const directory = path.resolve("work/runtime-fixtures", id());
  await mkdir(directory, { recursive: true });
  await atomicJson(path.join(directory, "ownership.json"), {
    absolutePath: directory,
    task: purpose.startsWith("standalone") ? "workflow-runtime-standalone" : purpose.startsWith("stage-d") ? "workflow-runtime-stage-d" : purpose.startsWith("stage-c") ? "workflow-runtime-stage-c" : purpose.startsWith("stage-b") ? "workflow-runtime-stage-b" : "workflow-runtime-stage-a",
    purpose,
    createdAt: new Date().toISOString(),
    retention: "acceptance-evidence",
  });
  return directory;
}

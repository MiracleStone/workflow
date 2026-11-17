#!/usr/bin/env node
import { LanArtifactServer, type LanServerConfig } from "./lan-artifacts.js";
import { assert, json, safeCode } from "./util.js";
import { pathToFileURL } from "node:url";
import path from "node:path";

export async function runArtifactServer(configFile: string): Promise<void> {
  const config = await json<LanServerConfig>(configFile, 256 * 1024);
  const server = await LanArtifactServer.open(config), port = await server.listen();
  let stopping = false;
  const stop = () => { if (stopping) return; stopping = true; void server.close().then(() => process.exit(0), () => process.exit(1)); };
  process.once("SIGINT", stop); process.once("SIGTERM", stop);
  process.stdout.write(JSON.stringify({ ready: true, backendId: config.backendId, port, protocol: "agents-team-artifact-v1", payloadPath: "direct-worker-to-lan-backend" }) + "\n");
}
export async function artifactMain(args: string[]): Promise<void> {
  assert(args.length === 2 && args[0] === "--config" && args[1], "artifact_config_required");
  await runArtifactServer(args[1]);
}
if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  await artifactMain(process.argv.slice(2)).catch(error => { process.stderr.write(JSON.stringify({ error: safeCode(error) }) + "\n"); process.exitCode = 1; });
}

export const testedCodexVersion = "0.163.0-alpha.11.1";
export const testedCodexVersions = Object.freeze([
  "0.163.0-alpha.10.2",
  "0.163.0-alpha.11",
  testedCodexVersion,
  "0.166.0-alpha.5.1",
  "0.166.0-alpha.6",
  "0.167.0-alpha.3.2",
  "0.167.0-alpha.4.1",
  "0.169.0-alpha.11.1",
] as const);

export function parseTestedCodexVersion(output: unknown): string | undefined {
  if (typeof output !== "string") return undefined;
  const line = output.trim();
  return testedCodexVersions.find((version) => line === `codex-cli ${version}`);
}

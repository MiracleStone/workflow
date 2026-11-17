import type { TeamConfig, Demand } from "../../src/runtime/contracts.js";
const demand: Demand = {
  memoryBytes: 100,
  cpuUnits: 1,
  diskBytes: 100,
  exclusive: [],
};
export const config: TeamConfig = {
  teamId: "test",
  codexHome: "F:/unused-native-home",
  stateRoot: "F:/unused",
  workspaceRoot: "F:/unused-workspaces",
  executable: process.execPath,
  executableArgs: [],
  capacity: { memoryBytes: 1000, cpuUnits: 10, diskBytes: 1000, exclusive: [] },
  userReserve: { memoryBytes: 50, cpuUnits: 0, diskBytes: 50, exclusive: [] },
  observationMaxAgeMs: 1000,
  groups: { main: { concurrency: 2, cooldownMs: 100, maxCooldownMs: 1000 } },
  profiles: {
    test: {
      model: "test",
      effort: "low",
      sandbox: "read-only",
      network: false,
    },
  },
  templates: { small: { minimum: demand, maximum: demand } },
  maxTurnMs: 5000,
};

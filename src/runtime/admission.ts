import type { Demand, TeamConfig } from "./contracts.js";
export interface Observation {
  at: number;
  available: Omit<Demand, "exclusive">;
  consumed: Record<string, Omit<Demand, "exclusive">>;
  complete: boolean;
  retainedDiskBytes?: number;
}
export interface Commitment {
  id: string;
  demand: Demand;
  group: string;
  turn: boolean;
  uncertain: boolean;
}
export type Admission =
  | { kind: "admitted" }
  | {
      kind: "waiting";
      reason:
        | "quota"
        | "resources"
        | "stale-observation"
        | "drain"
        | "recovery";
    }
  | { kind: "blocked"; reason: "authentication" | "policy" };
export interface Quota {
  kind: "ready" | "cooldown" | "probing" | "blocked-auth" | "blocked-quota";
  until: number;
  started: number;
  probe: string | null;
  elapsedMs?: number;
}
export function decide(
  config: TeamConfig,
  demand: Demand,
  group: string,
  commitments: Commitment[],
  observation: Observation,
  quota: Quota,
  now: number,
): Admission {
  const gate = decideQuota(config, group, commitments, quota, now);
  if (gate.kind !== "admitted") return gate;
  if (!config.unboundedExecution && (
    !observation.complete ||
    now - observation.at > config.observationMaxAgeMs ||
    observation.at > now + 1000
  ))
    return { kind: "waiting", reason: "stale-observation" };
  if (
    commitments.some((c) =>
      c.demand.exclusive.some((key) => demand.exclusive.includes(key)),
    )
  )
    return { kind: "waiting", reason: "resources" };
  if (config.unboundedExecution) return { kind: "admitted" };
  for (const key of ["memoryBytes", "cpuUnits", "diskBytes"] as const) {
    const total = commitments.reduce((sum, c) => sum + c.demand[key], 0);
    const remaining = commitments.reduce(
      (sum, c) => sum + Math.max(0, c.demand[key] - (c.uncertain ? 0 : (observation.consumed[c.id]?.[key] ?? 0))),
      0,
    );
    if (
      demand[key] > config.capacity[key] - total - (key === "diskBytes" ? (observation.retainedDiskBytes ?? 0) : 0) ||
      demand[key] > observation.available[key] - config.userReserve[key] - remaining
    ) return { kind: "waiting", reason: "resources" };
  }
  return { kind: "admitted" };
}
export function decideQuota(
  config: TeamConfig,
  group: string,
  commitments: Pick<Commitment, "group" | "turn">[],
  quota: Quota,
  now: number,
): Admission {
  if (quota.kind === "blocked-auth")
    return { kind: "blocked", reason: "authentication" };
  if (quota.kind === "blocked-quota")
    return { kind: "waiting", reason: "quota" };
  if (
    (quota.kind === "cooldown" && now < quota.until) ||
    quota.kind === "probing"
  )
    return { kind: "waiting", reason: "quota" };
  const configured = config.groups[group];
  if (!configured) return { kind: "blocked", reason: "policy" };
  if (
    commitments.filter((c) => c.group === group && c.turn).length >=
    configured.concurrency
  )
    return { kind: "waiting", reason: "quota" };
  return { kind: "admitted" };
}

import {cpus,freemem} from "node:os";
import {statfs} from "node:fs/promises";
import type {TeamConfig} from "./contracts.js";
import type {Ledger} from "./ledger.js";
import {inventoryMaintenanceDirectories} from "./process.js";
import {sleep,monotonicNow} from "./util.js";

interface MaintenanceDemand { memoryBytes: number; cpuUnits: number; diskBytes: number }
interface MaintenanceApproval { sampledAt: number; memoryReserveBytes: number; diskReserveBytes: number }

function cpuTimes() {
  const processors=cpus();
  return {count:processors.length,idle:processors.reduce((sum,cpu)=>sum+cpu.times.idle,0),
    total:processors.reduce((sum,cpu)=>sum+Object.values(cpu.times).reduce((left,right)=>left+right,0),0)};
}

export function linkMaintenance(config: TeamConfig, ledger: Ledger, hostIdle: () => boolean, revision: () => number) {
  const approvals=new WeakMap<MaintenanceApproval,{started:number;revision:number}>();
  let claimed=false;
  const idle=() => !ledger.closed && ledger.getMeta("drain")===true && ledger.getMeta("recovering")===false
    && hostIdle() && !ledger.readers().some(reader=>reader.occupancy)
    && ledger.attempts().every(attempt=>!attempt.occupancy && ["completed","failed","cancelled"].includes(attempt.phase));
  const stillAllowed=(approval: MaintenanceApproval) => approvals.has(approval) && idle()
    && approval.memoryReserveBytes===config.userReserve.memoryBytes && approval.diskReserveBytes===config.userReserve.diskBytes
    && revision()===approvals.get(approval)!.revision
    && monotonicNow()-approvals.get(approval)!.started>=0
    && monotonicNow()-approvals.get(approval)!.started<=Math.min(1000,config.observationMaxAgeMs)
    && Date.now()>=approval.sampledAt && Date.now()-approval.sampledAt<=1000;
  return {
    async prepare(demand: Readonly<MaintenanceDemand>): Promise<MaintenanceApproval|null> {
      if(claimed || process.platform!=="win32" || !idle()
        || demand.memoryBytes!==536870912 || demand.cpuUnits!==0.5 || demand.diskBytes!==16777216
        || (["memoryBytes","cpuUnits","diskBytes"] as const).some(key=>demand[key]>config.capacity[key]))return null;
      claimed=true;
      let accepted=false;
      try {
        const started=monotonicNow(),sampledAt=Date.now(),version=revision(),first=cpuTimes();
        const [inventoryResult,hardwareResult]=await Promise.allSettled([
          inventoryMaintenanceDirectories([config.stateRoot,config.workspaceRoot]),
          sleep(100).then(async()=>({cpu:cpuTimes(),disk:await statfs(config.stateRoot),memory:freemem()})),
        ]);
        if(inventoryResult.status!=="fulfilled" || hardwareResult.status!=="fulfilled")return null;
        const inventory=inventoryResult.value,disk=hardwareResult.value;
        const approval={sampledAt,memoryReserveBytes:config.userReserve.memoryBytes,diskReserveBytes:config.userReserve.diskBytes};
        approvals.set(approval,{started,revision:version});
        const availableCpu=disk.cpu.count*Math.max(0,disk.cpu.idle-first.idle)/Math.max(1,disk.cpu.total-first.total);
        if(!stillAllowed(approval) || inventory.bytes+demand.diskBytes>config.capacity.diskBytes
          || Number(disk.disk.bavail)*Number(disk.disk.bsize)-demand.diskBytes<config.userReserve.diskBytes
          || disk.memory-demand.memoryBytes<config.userReserve.memoryBytes
          || availableCpu-demand.cpuUnits<config.userReserve.cpuUnits)return null;
        accepted=true;return approval;
      } catch { return null; }
      finally { if(!accepted)claimed=false; }
    },
    stillAllowed,
    release(approval: Readonly<MaintenanceApproval>) {
      if(approvals.delete(approval))claimed=false;
    },
  };
}

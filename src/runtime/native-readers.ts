import path from "node:path";
import type { TeamConfig } from "./contracts.js";
import type { Attempt, Ledger, Reader } from "./ledger.js";
import { backendLaunch, connectBackend, type AgentSession } from "./backend.js";
import { inspectJob, launchOwned, type OwnedProcess } from "./process.js";
import { observe } from "./observation.js";
import { assert, SafeError, sleep } from "./util.js";
import type { Observation } from "./admission.js";

interface Slot {
  reader: Reader;
  directory: string;
  busy: boolean;
  ready: Promise<AgentSession>;
  controller: AbortController;
  owned?: OwnedProcess;
  timer?: NodeJS.Timeout;
  closing?: Promise<void>;
  uncertain?: boolean;
}

/** Keeps only owned transports warm; every page is read again from the native source. */
export class NativeReaders {
  private readonly slots = new Set<Slot>();
  private epoch = 0;
  private closed = false;
  constructor(readonly config: TeamConfig, readonly ledger: Ledger, private readonly observation: () => Promise<Observation> = () => observe(config, ledger)) {}
  owns(readerId: string): boolean { return [...this.slots].some(slot => slot.reader.id === readerId && !slot.uncertain); }
  private stop(slot: Slot): Promise<void> {
    if (slot.closing) return slot.closing;
    slot.controller.abort(new SafeError("cancelled"));
    if (slot.timer) clearTimeout(slot.timer);
    slot.closing = (async () => {
      try { await slot.ready; } catch {}
      if (slot.owned) this.ledger.releaseReader(slot.reader, await slot.owned.stop());
      else {
        const state = await inspectJob(slot.reader.token, slot.directory);
        assert(state === "empty" || state === "absent", "reader_exit_uncertain");
        this.ledger.releaseReader(slot.reader, {
          token: slot.reader.token, jobName: `Local\\AgentsTeam-${slot.reader.token}`, kind: state === "empty" ? "empty-job" : "absent-job", at: new Date().toISOString(),
        });
      }
      this.slots.delete(slot);
    })().catch(error => { slot.uncertain = true; throw error; });
    return slot.closing;
  }
  async release(sourceAttemptIds?: readonly string[]): Promise<void> {
    if (!sourceAttemptIds) this.epoch++;
    const sources = sourceAttemptIds ? new Set(sourceAttemptIds) : undefined;
    const results = await Promise.allSettled([...this.slots].filter(slot => !sources || sources.has(slot.reader.sourceAttemptId)).map(slot => this.stop(slot)));
    assert(results.every(result => result.status === "fulfilled"), "reader_exit_uncertain");
  }
  async close(): Promise<void> { this.closed = true; await this.release(); }
  async releaseIdle(): Promise<void> { await Promise.all([...this.slots].filter(slot => !slot.busy).map(slot => this.stop(slot))); }
  async read(attempt: Attempt, cursor: string | null, limit: number, signal?: AbortSignal): Promise<unknown> {
    const epoch = this.epoch;
    assert(!this.ledger.runCancellation(attempt.runId), "cancelled");
    assert(!this.closed && !signal?.aborted && this.ledger.getMeta("drain") !== true, "reader_draining");
    let slot = [...this.slots].find(value => !value.busy && !value.closing && value.reader.sourceAttemptId === attempt.id);
    if (slot) { slot.busy = true; if (slot.timer) clearTimeout(slot.timer); }
    else {
      const idle = [...this.slots].find(value => !value.busy && !value.closing);
      if (idle) await this.stop(idle);
      const deadline = performance.now() + 1000;
      let reader: Reader;
      for (;;) {
        const observation = await this.observation();
        assert(!this.closed && epoch === this.epoch && !signal?.aborted && this.ledger.getMeta("drain") !== true, "reader_draining");
        try { reader = this.ledger.reserveReader(attempt, this.config, observation); break; }
        catch (error) {
          if (!(error instanceof SafeError) || error.code !== "reader_resources_unavailable" || performance.now() >= deadline) throw error;
          await sleep(100, signal);
        }
      }
      const directory = path.join(this.config.stateRoot, "reads", reader.id);
      const created = { reader, directory, busy: true, controller: new AbortController() } as Slot;
      created.ready = (async () => {
        created.owned = await launchOwned({ ...await backendLaunch(this.config, directory), cwd: this.config.stateRoot,
          directory, token: reader.token, signal: created.controller.signal });
        const rpc = connectBackend(this.config, created.owned, directory, () => {});
        rpc.once("closed", () => { if (!created.busy) void this.stop(created).catch(() => {}); });
        return rpc;
      })();
      this.slots.add(created); slot = created;
    }
    const current = slot;
    const abort = () => { void this.stop(current).catch(() => {}); };
    signal?.addEventListener("abort", abort, { once: true });
    let success = false;
    try {
      const rpc = await current.ready;
      assert(!current.closing && !signal?.aborted, "control_read_aborted");
      const page = await rpc.read(attempt.session!.threadId, cursor, limit);
      assert(!current.closing && !signal?.aborted, "control_read_aborted"); success = true; return page;
    } catch { throw new SafeError(signal?.aborted ? "control_read_aborted" : "conversation_unavailable"); }
    finally {
      signal?.removeEventListener("abort", abort); current.busy = false;
      if (success && !current.closing && !this.closed && epoch === this.epoch && this.ledger.getMeta("drain") !== true && (this.config.nativeReaderIdleMs ?? 0) > 0) {
        current.timer = setTimeout(() => { void this.stop(current).catch(() => {}); }, this.config.nativeReaderIdleMs); current.timer.unref();
      } else await this.stop(current);
    }
  }
}

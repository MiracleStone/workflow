import { EventEmitter } from "node:events";
import { StringDecoder } from "node:string_decoder";
import type { OwnedProcess } from "./process.js";
import type { ExecuteOptions } from "./backend.js";
import { assert, SafeError, safeCode, canonical } from "./util.js";

export class BackendRpc extends EventEmitter {
  private next = 1;
  private buffer = "";
  private decoder = new StringDecoder("utf8");
  private closed = false;
  private pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void; timer: NodeJS.Timeout | undefined }>();
  private active?: ExecuteOptions;
  constructor(readonly owned: OwnedProcess, readonly feedback: (kind: "ready" | "rate-limit" | "auth") => void) {
    super();
    owned.child.stdout.on("data", (chunk: Buffer) => this.receive(chunk));
    owned.child.once("close", () => this.fail("native_transport_closed"));
    owned.child.once("error", () => this.fail("native_transport_error"));
    owned.child.stdin.on("error", () => this.fail("native_transport_error"));
  }
  private fail(code: string) {
    if (this.closed) return;
    this.closed = true;
    for (const value of this.pending.values()) { clearTimeout(value.timer); value.reject(new SafeError(code)); }
    this.pending.clear(); this.emit("closed", code);
  }
  private send(value: unknown) { assert(!this.closed, "native_transport_closed"); this.owned.child.stdin.write(JSON.stringify(value) + "\n"); }
  private receive(chunk: Buffer) {
    if (this.closed) return;
    this.buffer += this.decoder.write(chunk);
    if (Buffer.byteLength(this.buffer) > 1024 * 1024) { this.fail("native_frame_too_large"); this.owned.child.stdin.destroy(); return; }
    for (;;) {
      const end = this.buffer.indexOf("\n"); if (end < 0) return;
      const line = this.buffer.slice(0, end); this.buffer = this.buffer.slice(end + 1);
      let frame: Record<string, unknown>;
      try { const parsed: unknown = JSON.parse(line); assert(parsed && typeof parsed === "object" && !Array.isArray(parsed), "native_frame_invalid"); frame = parsed as Record<string, unknown>; }
      catch { this.fail("native_frame_invalid"); this.owned.child.stdin.destroy(); return; }
      if (frame.event === "thread" && typeof frame.id === "string") this.active?.onThread(frame.id);
      else if (frame.event === "turn" && typeof frame.id === "string") this.active?.onTurn(frame.id);
      else if (frame.event === "tool") void this.tool(frame);
      else if (typeof frame.id === "number") {
        const value = this.pending.get(frame.id); if (!value) continue;
        this.pending.delete(frame.id); clearTimeout(value.timer);
        if (typeof frame.error === "string") {
          const code = /^[a-z][a-z0-9_]{0,100}$/.test(frame.error) ? frame.error : "native_execution_failed";
          if (code === "provider_rate_limit") this.feedback("rate-limit");
          if (code === "provider_authentication") this.feedback("auth");
          value.reject(new SafeError(code));
        } else value.resolve(frame.result);
      } else { this.fail("native_frame_invalid"); this.owned.child.stdin.destroy(); return; }
    }
  }
  private async tool(frame: Record<string, unknown>) {
    try {
      assert(this.active?.toolCall && typeof frame.name === "string" && typeof frame.callId === "string"
        && ["peer_status", "peer_send", "peer_inbox"].includes(frame.name), "peer_scope_rejected");
      const result = await this.active.toolCall(frame.name, frame.arguments);
      assert(Buffer.byteLength(canonical(result)) <= 44 * 1024, "peer_response_limit");
      this.send({ method: "toolResult", callId: frame.callId, result });
    } catch (error) { if (!this.closed) this.send({ method: "toolResult", callId: frame.callId, error: safeCode(error) }); }
  }
  private request(method: string, params: unknown, timeout: number | undefined): Promise<unknown> {
    assert(!this.closed, "native_transport_closed"); const id = this.next++;
    return new Promise((resolve, reject) => {
      const timer = timeout === undefined ? undefined :
        setTimeout(() => { this.pending.delete(id); reject(new SafeError("native_request_timeout")); }, timeout);
      this.pending.set(id, { resolve, reject, timer }); this.send({ id, method, params });
    });
  }
  async execute(options: ExecuteOptions): Promise<{ threadId: string; turnId: string }> {
    assert(!this.active, "backend_execution_active");
    assert(options.profile.sandbox === "danger-full-access" && options.profile.network, "backend_policy_unsupported");
    assert(!options.signal.aborted, "cancelled");
    await this.owned.birth;
    this.active = options;
    const abort = () => { void this.owned.stop().catch(() => {}); };
    options.signal.addEventListener("abort", abort, { once: true });
    const timer = options.maxMs === undefined ? undefined : setTimeout(() => { this.fail("backend_timeout"); abort(); }, options.maxMs);
    try {
      const result = await this.request("execute", { cwd: options.cwd, profile: options.profile, prompt: options.prompt, tools: options.tools ?? [] },
        options.maxMs === undefined ? undefined : options.maxMs + 5000);
      assert(result && typeof result === "object" && "threadId" in result && "turnId" in result
        && typeof result.threadId === "string" && typeof result.turnId === "string", "native_completion_missing");
      this.feedback("ready"); return { threadId: result.threadId, turnId: result.turnId };
    } finally { delete this.active; clearTimeout(timer); options.signal.removeEventListener("abort", abort); }
  }
  async read(threadId: string, cursor: string | null, limit: number): Promise<unknown> {
    assert(Number.isSafeInteger(limit) && limit > 0 && limit <= 50, "native_page_invalid");
    await this.owned.birth;
    const result = await this.request("read", { threadId, cursor, limit }, 30000);
    assert(result && typeof result === "object" && "data" in result && Array.isArray(result.data)
      && Buffer.byteLength(JSON.stringify(result)) <= 256 * 1024, "native_page_invalid");
    return result;
  }
  interactions(): unknown { return { requests: [] }; }
  validateAnswer(_id: string, _answers: unknown): void { throw new SafeError("backend_questions_unsupported"); }
  answer(id: string, answers: unknown): void { this.validateAnswer(id, answers); }
  async steer(_threadId: string, _expectedTurnId: string, _text: string): Promise<void> { throw new SafeError("backend_steer_unsupported"); }
}


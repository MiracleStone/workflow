import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdir, open, realpath, type FileHandle } from "node:fs/promises";
import path from "node:path";
import { assert, atomicJson } from "./util.js";

type Fields = Record<string, unknown>;
function fields(value: unknown): Fields | undefined {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Fields : undefined;
}

const toolKinds = new Set([
  "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall", "webSearch",
  "imageView", "imageGeneration", "collabAgentToolCall", "contextCompaction",
]);
const terminalStatuses = new Set(["completed", "failed", "interrupted", "cancelled"]);
const itemStatuses = new Set([...terminalStatuses, "inProgress", "in_progress", "declined"]);
const archiveBufferRecords = 256;
const archiveMessageCharacters = 16 * 1024;
const safeId = /^[\w-]{1,255}$/;
const credentialName = /(?:authorization|x-api-key|api[_-]?key|(?:access|refresh)[_-]?token|_?authToken|token|password|client[_-]?secret|secret|set-cookie|cookie|(?:device|user)[_-]?code)/.source;
const credentialValue = /(?:(?:bearer|basic)\s+[a-z0-9._~+\/=-]+|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\x60[^\x60\r\n]*\x60|[^\s,;}\x60]+)/.source;
const credentialAssignment = new RegExp(
  String.raw`(\b${credentialName}\b["']?\s*(?:[:=]|\bis\b\s*[:=]?)\s*|--${credentialName}\b\s+|\b(?:npm|pnpm|yarn)\s+config\s+set\s+${credentialName}\b\s+)${credentialValue}`,
  "gi",
);

function known(value: unknown, allowed: Set<string>): string | undefined {
  return typeof value === "string" && allowed.has(value) ? value : undefined;
}

function redact(text: string): string {
  return text
    .replace(/-----BEGIN [^-\r\n]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-\r\n]*PRIVATE KEY-----|$)/gi, "[redacted private key]")
    .replace(credentialAssignment, "$1[redacted]")
    .replace(/\b(?:bearer|basic)\s+[a-z0-9._~+\/=-]{10,}/gi, "[redacted authorization]")
    .replace(/\b(?:sk-[\w-]{8,}|gh[pousr]_[\w-]{8,}|github_pat_[\w-]{8,}|xox[baprs]-[\w-]{8,}|eyJ[\w-]+\.[\w-]+\.[\w-]+|(?:AKIA|ASIA)[A-Z0-9]{16})\b/g, "[redacted token]")
    .replace(/(\b[a-z][a-z0-9+.-]*:\/\/)[^\s:/@]+:[^\s/@]+@/gi, "$1[redacted]@");
}

interface ArchiveEvent { turnId: string; data: Fields; terminal?: boolean; text?: string; truncated?: boolean }

function projectEvent(method: string, params: Fields, time: Fields): ArchiveEvent | undefined {
  if (method === "turn/started" || method === "turn/completed") {
    const turn = fields(params.turn);
    if (typeof turn?.id !== "string") return;
    const terminal = method === "turn/completed";
    const status = known(turn.status, terminal ? terminalStatuses : itemStatuses);
    if (terminal && !status) return;
    return { turnId: turn.id, data: { ...time, type: method, status }, terminal };
  }
  if ((method !== "item/started" && method !== "item/completed") || typeof params.turnId !== "string") return;
  const item = fields(params.item);
  if (typeof item?.type !== "string") return;
  const itemId = typeof item.id === "string" && safeId.test(item.id) ? item.id : undefined;
  if (item.type === "agentMessage") {
    if (method !== "item/completed" || typeof item.text !== "string" ||
      (item.phase != null && item.phase !== "commentary" && item.phase !== "final_answer")) return;
    return { turnId: params.turnId, data: { ...time, type: "assistantMessage", itemId, phase: item.phase }, text: item.text };
  }
  if (!toolKinds.has(item.type)) return;
  return { turnId: params.turnId, data: {
    ...time, type: method, itemId, tool: item.type, status: known(item.status, itemStatuses),
    durationMs: Number.isSafeInteger(item.durationMs) && Number(item.durationMs) >= 0 ? item.durationMs : undefined,
    exitCode: item.type === "commandExecution" && Number.isSafeInteger(item.exitCode) ? item.exitCode : undefined,
  } };
}

/** An opt-in copy of selected events from the owned native transport. */
export class SessionArchive {
  private readonly openedAt = new Date().toISOString();
  private readonly sessionStart = performance.now();
  private readonly directory: string;
  private readonly pending: ArchiveEvent[] = [];
  private writes: Promise<void>;
  private file?: FileHandle;
  private threadId?: string;
  private turnId?: string;
  private terminal = false;
  private failed = false;
  private prepared = false;
  private finished?: Promise<void>;
  private count = 0;
  private enqueued = 0;
  private droppedRecords = 0;
  private truncatedMessages = 0;

  constructor(private readonly stateRoot: string, private readonly identity: { attemptId: string; runId: string; taskId: string }) {
    const root = path.resolve(stateRoot, "session-archives");
    this.directory = path.join(root, identity.attemptId);
    this.writes = this.setup(root).catch(() => { this.failed = true; });
  }

  private async setup(root: string): Promise<void> {
    assert(safeId.test(this.identity.attemptId), "session_archive_identity");
    await mkdir(root, { recursive: true, mode: 0o700 });
    await this.assertArchivePath(root);
    await mkdir(this.directory, { mode: 0o700 });
    this.prepared = true;
    await this.receipt("recording");
    this.file = await open(path.join(this.directory, "events.jsonl"), "wx", 0o600);
  }

  bindThread(threadId: string): void {
    this.threadId = threadId;
    this.append({ ...this.receiveTime(), type: "thread.identified", threadId });
  }

  bindTurn(turnId: string): void {
    this.turnId = turnId;
    this.append({ ...this.receiveTime(), type: "turn.identified", turnId });
    for (const event of this.pending.splice(0)) this.accept(event);
  }

  observe(method: string, params: Fields): void {
    if (this.finished || this.terminal || this.threadId === undefined || this.threadId !== params.threadId) return;
    const event = projectEvent(method, params, this.receiveTime());
    if (!event || (this.turnId !== undefined && event.turnId !== this.turnId)) return;
    // Keep one slot for turn.identified when notifications precede the reply.
    if (this.enqueued + this.pending.length >= archiveBufferRecords - (this.turnId === undefined ? 1 : 0)) {
      this.markIncomplete();
      return;
    }
    if (event.text !== undefined) {
      event.truncated = event.text.length > archiveMessageCharacters;
      if (event.truncated) event.data.textOmitted = "archiveTextLimit";
      else event.data.text = redact(event.text);
      delete event.text;
    }
    if (this.turnId === undefined) this.pending.push(event);
    else this.accept(event);
  }

  markIncomplete(): void {
    this.droppedRecords++;
  }

  private receiveTime(): { at: string; elapsedMs: number } {
    return { at: new Date().toISOString(), elapsedMs: performance.now() - this.sessionStart };
  }

  private accept(event: ArchiveEvent): void {
    if (this.terminal || event.turnId !== this.turnId) return;
    if (event.truncated) this.truncatedMessages++;
    this.append(event.data);
    if (event.terminal) this.terminal = true;
  }

  private append(record: Fields): void {
    this.enqueued++;
    this.writes = this.writes.then(async () => {
      if (this.failed || !this.file) return;
      await this.file.writeFile(JSON.stringify({ sequence: this.count + 1, ...record }) + "\n");
      this.count++;
    }).catch(() => { this.failed = true; }).finally(() => { this.enqueued--; });
  }

  finish(): Promise<void> {
    this.droppedRecords += this.pending.length;
    this.pending.length = 0;
    return this.finished ??= this.writes.then(() => this.seal()).catch(() => this.unavailable()).catch(() => {});
  }

  private async seal(): Promise<void> {
    assert(this.prepared, "session_archive_path");
    if (!this.file) return this.receipt("unavailable");
    try { await this.file.sync(); }
    catch { this.failed = true; }
    finally {
      try { await this.file.close(); } catch { this.failed = true; }
    }
    const digest = createHash("sha256");
    let bytes = 0;
    try {
      for await (const chunk of createReadStream(path.join(this.directory, "events.jsonl"))) {
        bytes += chunk.length;
        digest.update(chunk);
      }
    } catch {
      return this.receipt("unavailable");
    }
    const status = this.terminal && !this.failed && !this.droppedRecords && !this.truncatedMessages ? "complete" : "incomplete";
    await this.receipt(status, { finishedAt: new Date().toISOString(), bytes, sha256: digest.digest("hex"), records: this.count, writeFailed: this.failed,
      droppedRecords: this.droppedRecords, truncatedMessages: this.truncatedMessages });
  }

  private async assertArchivePath(directory: string): Promise<void> {
    const actual = await realpath(directory);
    assert(process.platform === "win32" ? actual.toLowerCase() === directory.toLowerCase() : actual === directory, "session_archive_path");
  }

  private async unavailable(): Promise<void> {
    assert(safeId.test(this.identity.attemptId), "session_archive_identity");
    const existing = path.resolve(this.stateRoot, "processes", this.identity.attemptId);
    await this.assertArchivePath(existing);
    await this.receipt("unavailable", { finishedAt: new Date().toISOString() }, path.join(existing, "session-archive-unavailable.json"));
  }

  private receipt(status: "recording" | "complete" | "incomplete" | "unavailable", data: Fields = {},
    file = path.join(this.directory, "receipt.json")): Promise<void> {
    return atomicJson(file, {
      version: 1, ...this.identity, threadId: this.threadId, turnId: this.turnId,
      status, openedAt: this.openedAt, ...data,
    });
  }
}

import http from 'node:http';
import { randomBytes } from 'node:crypto';
import type { Socket } from 'node:net';
import type { WorkflowStore } from '@nomi-ai/workflow';

export type CentralTaskState = 'pending' | 'running' | 'completed' | 'failed' | 'cancelled' | 'skipped';
export interface AgentSession { endpoint: string; token: string; taskId: string; attempt: number }
export interface CentralMessage { sequence: number; from: string; to: string; body: string; type?: 'progress' | 'request' | 'report'; idempotencyKey?: string; at: number }
interface Document { formatVersion: 1; runId: string; tasks: Record<string, { state: CentralTaskState; attempt: number; summary?: string }>; messages: CentralMessage[] }
export interface CentralScheduler {
  openSession(taskId: string, attempt: number): Promise<AgentSession>;
  setTaskState(taskId: string, state: CentralTaskState, summary?: string): Promise<void>;
  close(): Promise<void>;
}
const terminal = (state: CentralTaskState) => ['completed', 'failed', 'cancelled', 'skipped'].includes(state);
const states: CentralTaskState[] = ['pending', 'running', 'completed', 'failed', 'cancelled', 'skipped'];
const object = (value: unknown): value is Record<string, unknown> => !!value && typeof value === 'object' && !Array.isArray(value);
class ApiError extends Error { constructor(readonly status: number, message: string) { super(message); } }
const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

/** Caller holds the workflow run lock. Tokens are ephemeral and never persisted. */
export async function createCentralScheduler(options: { store: WorkflowStore; runId: string; taskIds: string[] }): Promise<CentralScheduler> {
  const { store, runId, taskIds } = options;
  if (!runId.trim() || runId.length > 256 || !taskIds.length || taskIds.length > 1000
    || new Set(taskIds).size !== taskIds.length || taskIds.some(id => !id.trim() || id.length > 256 || ['__proto__', 'constructor', 'prototype'].includes(id))) throw new Error('Invalid scheduler run or tasks');
  const key = `coordination/${encodeURIComponent(runId)}`;
  const saved = await store.read(key);
  let document: Document;
  let revision = saved?.revision ?? null;
  if (saved) {
    document = clone(saved.value) as unknown as Document;
    if (!object(document) || document.formatVersion !== 1 || document.runId !== runId || !object(document.tasks) || !Array.isArray(document.messages)
      || document.messages.length > 10000 || Object.keys(document.tasks).sort().join('\0') !== [...taskIds].sort().join('\0')
      || Object.values(document.tasks).some(task => !object(task) || !states.includes(task.state) || !Number.isSafeInteger(task.attempt) || task.attempt < 0 || (task.summary !== undefined && (typeof task.summary !== 'string' || Buffer.byteLength(task.summary) > 16384)))
      || document.messages.some((message, index) => !object(message) || message.sequence !== index + 1 || typeof message.from !== 'string' || typeof message.to !== 'string'
        || !Object.hasOwn(document.tasks, message.from) || !Object.hasOwn(document.tasks, message.to)
        || typeof message.body !== 'string' || Buffer.byteLength(message.body) > 16384 || !Number.isFinite(message.at)
        || (message.type !== undefined && !['progress', 'request', 'report'].includes(message.type))
        || (message.idempotencyKey !== undefined && (typeof message.idempotencyKey !== 'string' || !message.idempotencyKey || message.idempotencyKey.length > 256)))) throw new Error('Invalid persisted coordination state');
  } else {
    document = { formatVersion: 1, runId, tasks: Object.fromEntries(taskIds.map(id => [id, { state: 'pending', attempt: 0 }])), messages: [] };
    revision = (await store.compareAndSwap(key, null, document as never)).revision;
  }
  let closed = false;
  let queue: Promise<unknown> = Promise.resolve();
  const sessions = new Map<string, { taskId: string; attempt: number }>();
  const revoke = (taskId: string) => { for (const [token, session] of sessions) if (session.taskId === taskId) sessions.delete(token); };
  const serial = <T>(operation: () => Promise<T>): Promise<T> => {
    const result = queue.then(() => { if (closed) throw new ApiError(503, 'Scheduler closed'); return operation(); });
    queue = result.catch(() => {});
    return result;
  };
  const commit = async (next: Document) => {
    const result = await store.compareAndSwap(key, revision, next as never);
    document = next; revision = result.revision;
  };
  const known = (taskId: string) => { if (!Object.hasOwn(document.tasks, taskId)) throw new ApiError(400, 'Unknown task'); return document.tasks[taskId]!; };
  const authenticate = (token: string) => {
    const session = sessions.get(token);
    if (!session || terminal(known(session.taskId).state) || known(session.taskId).attempt !== session.attempt) throw new ApiError(401, 'Invalid session');
    return session;
  };
  const sockets = new Set<Socket>();
  const server = http.createServer(async (request, response) => {
    const reply = (status: number, value: unknown) => { if (!response.destroyed) { response.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); response.end(JSON.stringify(value)); } };
    try {
      if (request.headers.origin !== undefined) throw new ApiError(403, 'Origin requests are forbidden');
      if (request.method !== 'POST' || !['/v1/send', '/v1/inbox', '/v1/status'].includes(request.url ?? '')) throw new ApiError(404, 'Unknown endpoint');
      const auth = request.headers.authorization;
      if (!auth?.startsWith('Bearer ')) throw new ApiError(401, 'Session required');
      const token = auth.slice(7);
      authenticate(token);
      let size = 0; const chunks: Buffer[] = [];
      for await (const chunk of request) { const buffer = Buffer.from(chunk); size += buffer.length; if (size > 65536) throw new ApiError(413, 'Request too large'); chunks.push(buffer); }
      let body: Record<string, unknown>;
      try { const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString('utf8')); if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error(); body = parsed as Record<string, unknown>; } catch { throw new ApiError(400, 'Expected JSON object'); }
      const result = await serial(async () => {
        const session = authenticate(token);
        if (request.url === '/v1/status') { if (Object.keys(body).length) throw new ApiError(400, 'Unexpected status fields'); return { tasks: clone(document.tasks) }; }
        if (request.url === '/v1/inbox') {
          if (Object.keys(body).some(field => field !== 'after') || (body.after !== undefined && (!Number.isSafeInteger(body.after) || (body.after as number) < 0 || (body.after as number) > document.messages.length))) throw new ApiError(400, 'Invalid cursor');
          const messages = document.messages.filter(message => message.to === session.taskId && message.sequence > ((body.after as number | undefined) ?? 0)).slice(0, 100);
          return { messages: clone(messages), nextCursor: messages.length === 100 ? messages[99]!.sequence : document.messages.length };
        }
        if (Object.keys(body).some(field => !['to', 'body', 'type', 'idempotencyKey'].includes(field))) throw new ApiError(400, 'Unexpected message fields');
        if (typeof body.to !== 'string' || typeof body.body !== 'string' || Buffer.byteLength(body.body) > 16384
          || (body.type !== undefined && !['progress', 'request', 'report'].includes(body.type as string))
          || (body.idempotencyKey !== undefined && (typeof body.idempotencyKey !== 'string' || !body.idempotencyKey || body.idempotencyKey.length > 256))) throw new ApiError(400, 'Invalid message');
        known(body.to);
        const previous = body.idempotencyKey === undefined ? undefined : document.messages.find(message => message.from === session.taskId && message.idempotencyKey === body.idempotencyKey);
        if (previous) { if (previous.to !== body.to || previous.body !== body.body || previous.type !== body.type) throw new ApiError(409, 'Idempotency key conflicts'); return { message: clone(previous) }; }
        if (document.messages.length >= 10000) throw new ApiError(429, 'Message limit reached');
        const message: CentralMessage = { sequence: document.messages.length + 1, from: session.taskId, to: body.to, body: body.body, at: Date.now(), ...(body.type === undefined ? {} : { type: body.type as CentralMessage['type'] }), ...(body.idempotencyKey === undefined ? {} : { idempotencyKey: body.idempotencyKey as string }) };
        const next = clone(document); next.messages.push(message); await commit(next); return { message };
      });
      reply(200, result);
    } catch (error) { reply(error instanceof ApiError ? error.status : 500, { error: error instanceof ApiError ? error.message : 'Coordination persistence failed' }); }
  });
  server.requestTimeout = 10000; server.headersTimeout = 5000; server.keepAliveTimeout = 1000;
  server.setTimeout(10000, socket => socket.destroy());
  server.maxConnections = 128;
  server.on('connection', socket => { sockets.add(socket); socket.on('close', () => sockets.delete(socket)); });
  await new Promise<void>((resolve, reject) => { server.once('error', reject); server.listen(0, '127.0.0.1', () => { server.removeListener('error', reject); resolve(); }); });
  const endpoint = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
  return {
    openSession: (taskId, attempt) => serial(async () => {
      const task = known(taskId);
      if (!Number.isSafeInteger(attempt) || attempt < 1 || attempt < task.attempt || terminal(task.state)) throw new Error('Invalid task attempt or terminal task');
      const next = clone(document); next.tasks[taskId]!.attempt = attempt; await commit(next);
      revoke(taskId); const token = randomBytes(32).toString('hex'); sessions.set(token, { taskId, attempt }); return { endpoint, token, taskId, attempt };
    }),
    setTaskState: (taskId, state, summary) => serial(async () => {
      known(taskId);
      if (!states.includes(state) || (summary !== undefined && (typeof summary !== 'string' || Buffer.byteLength(summary) > 16384))) throw new Error('Invalid task state');
      const next = clone(document); next.tasks[taskId]!.state = state;
      if (summary !== undefined) next.tasks[taskId]!.summary = summary;
      await commit(next); if (terminal(state)) revoke(taskId);
    }),
    close: async () => {
      closed = true; sessions.clear(); for (const socket of sockets) socket.destroy();
      await new Promise<void>(resolve => server.close(() => resolve()));
      // Drain an in-flight persistence operation before the caller releases its
      // run lock. A replacement scheduler must not race a late old mutation.
      await queue;
    },
  };
}

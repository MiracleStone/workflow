import path from 'node:path';
import { StringDecoder } from 'node:string_decoder';
import type { Readable, Writable } from 'node:stream';
import { loadAgentLink, type AgentLinkProvider } from './optionalAgentLink.js';


import { MAX_REMOTE_FRAME_BYTES, parseRemoteAgentFrame, parseRemoteControlFrame,
  type RemoteAgentRequest, type RemoteCommandRequest } from './protocol.js';

export interface RemoteCommandProxyOptions {
  configFile: string;
  provider?: AgentLinkProvider;
  peerId: string;
  storeRoot?: string;
  input?: Readable;
  output?: Writable;
}

/** Fixed transport command: task argv never becomes the proxy's own command line. */
export async function runRemoteCommandProxy(options: RemoteCommandProxyOptions): Promise<number> {
  const { client: { loadConfig }, execution: { ExecutionBridgeError, requestRemoteCommand } } = options.provider ?? loadAgentLink();
  const config = loadConfig(path.resolve(options.configFile));
  if (config.peerId !== 'controller') throw new Error('Command proxy requires controller credentials');
  const input = options.input ?? process.stdin, output = options.output ?? process.stdout;
  const controller = new AbortController(), decoder = new StringDecoder('utf8');
  const started = Date.now();
  let pending = '', frameBytes = 0, request: RemoteAgentRequest | RemoteCommandRequest | undefined;
  let failure: Error | undefined, terminal = false, sequence = 0;
  let ready!: () => void;
  const start = new Promise<void>(resolve => { ready = resolve; });
  const fail = (error: unknown) => { failure ??= error instanceof Error ? error : new Error(String(error)); controller.abort(failure); ready(); };
  const onData = (chunk: Buffer | string) => {
    try {
      frameBytes += Buffer.byteLength(chunk);
      if (frameBytes > MAX_REMOTE_FRAME_BYTES) throw new Error('Proxy input exceeds frame limit');
      pending += typeof chunk === 'string' ? chunk : decoder.write(chunk);
      let newline;
      while ((newline = pending.indexOf('\n')) !== -1) {
        const line = pending.slice(0, newline); pending = pending.slice(newline + 1);
        frameBytes = Buffer.byteLength(pending);
        if (!line.trim()) continue;
        const frame = parseRemoteControlFrame(JSON.parse(line));
        if (frame.type === 'cancel') {
          if (!request || frame.requestId !== request.requestId) throw new Error('Proxy cancellation identity mismatch');
          controller.abort(new Error('Caller cancelled remote command'));
        } else {
          if (request) throw new Error('Proxy accepts one start request');
          request = frame; ready();
        }
      }
    } catch (error: any) { fail(error); }
  };
  const disconnect = () => { if (!terminal) fail(new Error('Caller disconnected from command proxy')); };
  const onError = (error: Error) => fail(error);
  input.on('data', onData); input.on('end', disconnect); input.on('close', disconnect); input.on('error', onError);
  output.on('error', onError);
  const signals = new Map<NodeJS.Signals, () => void>();
  if (input === process.stdin) for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP'] as const) {
    const handler = () => fail(new Error(`Command proxy received ${signal}`)); signals.set(signal, handler); process.on(signal, handler);
  }
  const write = async (value: unknown) => {
    const frame = parseRemoteAgentFrame(value);
    if (frame.requestId !== request?.requestId || frame.sequence !== sequence + 1 || terminal) throw new Error('Proxy frame identity or sequence mismatch');
    sequence = frame.sequence;
    if (frame.type === 'result') {
      if (frame.baseSnapshotHash !== request.snapshot.hash) throw new Error('Proxy result snapshot mismatch');
      terminal = true;
    }
    await new Promise<void>((resolve, reject) => output.write(`${JSON.stringify(frame)}\n`, error => error ? reject(error) : resolve()));
  };
  try {
    if (input.readableEnded || input.destroyed) disconnect();
    await start;
    if (failure || !request) throw failure ?? new Error('Proxy did not receive a start request');
    let result: unknown;
    try {
      result = await requestRemoteCommand({ config, peerId: options.peerId, request,
        storeDir: path.resolve(options.storeRoot ?? path.join(path.dirname(options.configFile), 'command-controller')),
        timeoutMs: request.timeoutMs || 24 * 60 * 60 * 1000, signal: controller.signal, exclusiveMailbox: true,
        onDiagnostic: (cause: unknown) => { process.stderr.write(`[remote-command] cancellation: ${JSON.stringify(cause)}\n`); },
        onFrame: write });
    } catch (error: any) {
      // These bridge outcomes explicitly confirm no executor invocation. Other
      // transport failures retain the caller's conservative unknown-cleanup path.
      if (!(error instanceof ExecutionBridgeError) || error.cleanupPending || ![
        'execution-cancelled-before-submit', 'execution-cancelled-before-invocation', 'execution-helper-busy',
      ].includes(error.code)) throw error;
      await write({ type: 'result', protocol: 1, requestId: request.requestId, sequence: sequence + 1,
        baseSnapshotHash: request.snapshot.hash, changes: [],
        result: { ok: false, exitCode: null, durationMs: Date.now() - started, summary: error.code } });
      return 1;
    }
    await write(result);
    return parseRemoteAgentFrame(result).type === 'result' && (result as { result: { ok: boolean } }).result.ok ? 0 : 1;
  } finally {
    input.removeListener('data', onData); input.removeListener('end', disconnect); input.removeListener('close', disconnect); input.removeListener('error', onError);
    output.removeListener('error', onError);
    for (const [signal, handler] of signals) process.removeListener(signal, handler);
  }
}

import path from 'node:path';
import { PassThrough, Writable } from 'node:stream';
import { StringDecoder } from 'node:string_decoder';
import { loadAgentLink, type AgentLinkProvider } from './optionalAgentLink.js';


import { runRemoteAgentStdio } from './stdio.js';
import { parseRemoteAgentFrame, parseRemoteControlFrame, type RemoteAgentResultFrame } from './protocol.js';

export interface RemoteCommandHelperOptions {
  configFile: string;
  provider?: AgentLinkProvider;
  storeRoot: string;
  workspaceRoot: string;
  signal?: AbortSignal;
  /** Graceful runtime update: finish the current invocation before exiting. */
  drainSignal?: AbortSignal;
  pollMs?: number;
  leaseMs?: number;
}

/** A paired peer owns one mailbox and creates one isolated command process at a time. */
export async function runRemoteCommandHelper(options: RemoteCommandHelperOptions): Promise<void> {
  const { client: { loadConfig, send }, execution: { runExecutionHelper } } = options.provider ?? loadAgentLink();
  const config = loadConfig(path.resolve(options.configFile));
  if (config.peerId === 'controller') throw new Error('Remote helper requires paired peer credentials');
  const signal = options.signal ?? new AbortController().signal;
  await runExecutionHelper({
    config, storeDir: path.resolve(options.storeRoot), workspaceRoot: path.resolve(options.workspaceRoot),
    signal, drainSignal: options.drainSignal, pollMs: options.pollMs, leaseMs: options.leaseMs, exclusiveMailbox: true,
    onReady: async () => { await send(config, { to: 'controller', type: 'helper.ready', payload: { protocol: 1, execution: 'remote-command',
      authentication: 'execution-host-local', workspaceRoot: path.resolve(options.workspaceRoot) } }); },
    async execute(value: unknown, context: { signal: AbortSignal; onFrame(frame: unknown): Promise<void> }) {
      const request = parseRemoteControlFrame(value);
      if (request.type === 'cancel') throw new Error('Helper requires an execution start request');
      const input = new PassThrough();
      const decoder = new StringDecoder('utf8');
      let pending = '', terminal: RemoteAgentResultFrame | undefined;
      const output = new Writable({ write(chunk: Buffer, _encoding, callback) {
        pending += decoder.write(chunk);
        void (async () => {
          let newline;
          while ((newline = pending.indexOf('\n')) !== -1) {
            const raw = pending.slice(0, newline); pending = pending.slice(newline + 1);
            if (!raw.trim()) continue;
            const frame = parseRemoteAgentFrame(JSON.parse(raw));
            if (frame.type === 'result') { terminal = frame; input.end(); }
            else await context.onFrame(frame);
          }
        })().then(() => callback(), error => callback(error as Error));
      } });
      const cancel = () => { if (!terminal && !input.writableEnded) input.write(`${JSON.stringify({ type: 'cancel', requestId: request.requestId })}\n`); };
      context.signal.addEventListener('abort', cancel, { once: true });
      try {
        const execution = runRemoteAgentStdio({ input, output, workspaceRoot: path.resolve(options.workspaceRoot) });
        input.write(`${JSON.stringify(request)}\n`);
        if (context.signal.aborted) cancel();
        await execution;
        if (!terminal) throw new Error('Remote execution ended without a terminal frame');
        return terminal;
      } finally {
        context.signal.removeEventListener('abort', cancel);
        if (!input.writableEnded) input.end();
        output.destroy();
      }
    },
  });
}

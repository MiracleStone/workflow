import { StringDecoder } from 'node:string_decoder';
import type { AgentOutputChunk } from '../agentAdapter.js';

/** Capture exposed CLI streams without log formatting or length limits. */
export function captureAgentOutput(
  child: { stdout: NodeJS.ReadableStream | null; stderr: NodeJS.ReadableStream | null },
  onOutput?: (event: AgentOutputChunk) => void,
): { readonly error?: Error } {
  let error: Error | undefined;
  const emit = (stream: AgentOutputChunk['stream'], text: string) => {
    if (!text || error) return;
    try { onOutput?.({ stream, text }); }
    catch (cause) { error = new Error('Agent output capture failed', { cause }); }
  };
  if (onOutput) for (const stream of ['stdout', 'stderr'] as const) {
    const decoder = new StringDecoder('utf8');
    child[stream]?.on('data', (chunk: Buffer | string) => emit(stream, typeof chunk === 'string' ? chunk : decoder.write(chunk)));
    child[stream]?.once('end', () => emit(stream, decoder.end()));
  }
  return { get error() { return error; } };
}

import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile, open } from "node:fs/promises";
import path from "node:path";
import { performance } from "node:perf_hooks";

export const id = () => randomUUID();
const clockOrigin = Date.now();
const clockStart = performance.now();
export const monotonicNow = () => clockOrigin + performance.now() - clockStart;
export const hash = (data: string | Buffer) =>
  createHash("sha256").update(data).digest("hex");
export const canonical = (value: unknown): string =>
  JSON.stringify(value, (_key, item: unknown) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(
          Object.entries(item).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0),
        )
      : item,
  );
export class SafeError extends Error {
  constructor(readonly code: string) {
    super(code);
  }
}
export function safeCode(error: unknown): string {
  return error instanceof SafeError ? error.code : "operation_failed";
}
export function assert(condition: unknown, code: string): asserts condition {
  if (!condition) throw new SafeError(code);
}
export async function json<T>(
  file: string,
  maxBytes = 1024 * 1024,
): Promise<T> {
  const handle = await open(file, "r");
  try {
    assert((await handle.stat()).size <= maxBytes, "json_size_limit");
    const buffer = Buffer.allocUnsafe(maxBytes + 1);
    let total = 0;
    while (total <= maxBytes) {
      const result = await handle.read(
        buffer,
        total,
        buffer.length - total,
        total,
      );
      total += result.bytesRead;
      if (result.bytesRead === 0) break;
    }
    assert(total <= maxBytes, "json_size_limit");
    return JSON.parse(buffer.subarray(0, total).toString("utf8")) as T;
  } finally {
    await handle.close();
  }
}
export async function atomicJson(file: string, value: unknown): Promise<void> {
  await mkdir(path.dirname(file), { recursive: true });
  const temporary = `${file}.${id()}.pending`;
  const handle = await open(temporary, "wx");
  try {
    await handle.writeFile(canonical(value));
    await handle.sync();
  } finally {
    await handle.close();
  }
  await rename(temporary, file);
}
export async function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) throw new SafeError("cancelled");
  await new Promise<void>((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(new SafeError("cancelled"));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", abort, { once: true });
  });
}

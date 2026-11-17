import { createConnection, createServer, type Server } from "node:net";
import { hostname, userInfo } from "node:os";
import { spawnSync } from "node:child_process";
import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { mkdir, readdir, readFile, realpath, stat } from "node:fs/promises";
import path from "node:path";
import type { TeamConfig } from "./contracts.js";
import { backendProvider } from "./backend.js";
import {
  assert,
  atomicJson,
  canonical,
  hash,
  json,
  SafeError,
  safeCode,
} from "./util.js";

export const hostId = hash(
  `${hostname()}\\${process.env.USERDOMAIN ?? ""}\\${userInfo().username}`,
).slice(0, 32);
export const machineId = hash(hostname().toLowerCase()).slice(0, 32);
export const pipeName = `\\\\.\\pipe\\agents-team-${hostId}`;
export async function assertSameVolume(
  stateRoot: string,
  workspaceRoot: string,
): Promise<void> {
  const [state, workspace] = await Promise.all([
    stat(stateRoot),
    stat(workspaceRoot),
  ]);
  assert(state.dev === workspace.dev, "workspace_volume_mismatch");
}
export async function initializeState(config: TeamConfig): Promise<void> {
  assert(process.platform === "win32", "platform_unsupported");
  const user = spawnSync("whoami.exe", ["/user", "/fo", "csv", "/nh"], {
    encoding: "utf8",
    windowsHide: true,
  });
  const sid = user.stdout.match(/S-1-5-[0-9-]+/)?.[0];
  assert(user.status === 0 && sid, "user_identity_unavailable");
  async function own(
    root: string,
    purpose: "state" | "workspaces",
  ): Promise<boolean> {
    const aclDescription = purpose === "state" || backendProvider(config) !== "codex"
      ? "current-user-and-system" : "current-user-system-and-root-only-sandbox-traversal";
    assert(
      path.parse(root).root.toLowerCase() !== root.toLowerCase(),
      "unsafe_state_root",
    );
    await mkdir(root, { recursive: true });
    assert(
      (await realpath(root)).toLowerCase() === path.resolve(root).toLowerCase(),
      "reparse_path_rejected",
    );
    const entries = await readdir(root);
    if (entries.length) {
      const owner = await json<{
        product?: string;
        hostId?: string;
        purpose?: string;
        acl?: string;
      }>(path.join(root, "owner.json")).catch(() => null);
      assert(
        owner?.product === "agents-team" &&
          owner.hostId === hostId &&
          (purpose === "state" || owner.purpose === "workspaces"),
        "state_root_not_owned",
      );
      if (purpose === "workspaces") assert(owner.acl === aclDescription, "workspace_backend_acl_changed");
      return false;
    }
    const acl = spawnSync(
      "icacls.exe",
      [
        root,
        "/inheritance:r",
        "/grant:r",
        `*${sid}:(OI)(CI)F`,
        "*S-1-5-18:(OI)(CI)F",
        ...(purpose === "workspaces" && backendProvider(config) === "codex" ? ["CodexSandboxUsers:(X)"] : []),
      ],
      { encoding: "utf8", windowsHide: true },
    );
    assert(acl.status === 0, "state_acl_failed");
    await atomicJson(path.join(root, "owner.json"), {
      product: "agents-team",
      hostId,
      purpose,
      createdAt: Date.now(),
      acl: aclDescription,
    });
    return true;
  }
  const created = await own(config.stateRoot, "state");
  await own(config.workspaceRoot, "workspaces");
  await assertSameVolume(config.stateRoot, config.workspaceRoot);
  if (created)
    await atomicJson(path.join(config.stateRoot, "auth.json"), {
      token: randomBytes(32).toString("hex"),
    });
}
async function token(config: TeamConfig): Promise<string> {
  const value = await json<{ token?: unknown }>(
    path.join(config.stateRoot, "auth.json"),
  );
  assert(
    typeof value.token === "string" && /^[a-f0-9]{64}$/.test(value.token),
    "local_auth_missing",
  );
  return value.token;
}
function authorized(given: unknown, expected: string): boolean {
  return (
    typeof given === "string" &&
    given.length === expected.length &&
    timingSafeEqual(Buffer.from(given), Buffer.from(expected))
  );
}
function proof(
  secret: string,
  purpose: string,
  clientNonce: string,
  serverNonce: string,
  payload = "",
): string {
  return createHmac("sha256", secret)
    .update(canonical({ purpose, clientNonce, serverNonce, payload }))
    .digest("hex");
}
function nonce(value: unknown): value is string {
  return typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
}
export async function serve(
  config: TeamConfig,
  handle: (method: string, args: Record<string, unknown>) => Promise<unknown>,
  address = pipeName,
): Promise<Server> {
  const secret = await token(config);
  const server = createServer((socket) => {
    socket.setTimeout(30000, () => socket.destroy());
    let buffer = Buffer.alloc(0),
      used = false,
      clientNonce = "",
      serverNonce = "";
    socket.on("data", (chunk: Buffer) => {
      if (used) return;
      if (buffer.length + chunk.length > 1024 * 1024) {
        socket.destroy();
        return;
      }
      buffer = Buffer.concat([buffer, chunk]);
      const end = buffer.indexOf(10);
      if (end < 0) return;
      const frame = buffer.subarray(0, end);
      buffer = buffer.subarray(end + 1);
      void (async () => {
        try {
          const request: unknown = JSON.parse(frame.toString("utf8"));
          assert(
            request && typeof request === "object" && !Array.isArray(request),
            "invalid_request",
          );
          const r = request as Record<string, unknown>;
          if (!clientNonce) {
            assert(
              nonce(r.clientNonce) && Object.keys(r).length === 1,
              "local_unauthorized",
            );
            clientNonce = r.clientNonce;
            serverNonce = randomBytes(32).toString("hex");
            socket.write(
              JSON.stringify({
                serverNonce,
                proof: proof(secret, "server", clientNonce, serverNonce),
              }) + "\n",
            );
            return;
          }
          used = true;
          assert(
            typeof r.method === "string" &&
              r.args &&
              typeof r.args === "object" &&
              !Array.isArray(r.args),
            "invalid_request",
          );
          assert(
            authorized(
              r.proof,
              proof(
                secret,
                "request",
                clientNonce,
                serverNonce,
                canonical({ method: r.method, args: r.args }),
              ),
            ),
            "local_unauthorized",
          );
          const result = await handle(
            r.method,
            r.args as Record<string, unknown>,
          );
          const body = JSON.stringify({ ok: true, result });
          assert(Buffer.byteLength(body) <= 512 * 1024, "response_too_large");
          socket.end(body + "\n");
        } catch (error) {
          used = true;
          socket.end(
            JSON.stringify({ ok: false, error: safeCode(error) }) + "\n",
          );
        }
      })();
    });
    socket.on("error", () => {});
  });
  server.maxConnections = 32;
  await new Promise<void>((resolve, reject) => {
    server.once("error", () =>
      reject(new SafeError("host_already_running_or_pipe_unavailable")),
    );
    server.listen(address, () => resolve());
  });
  return server;
}
export async function request(
  config: TeamConfig,
  method: string,
  args: Record<string, unknown>,
  address = pipeName,
): Promise<unknown> {
  const secret = await token(config);
  return await new Promise((resolve, reject) => {
    const socket = createConnection(address);
    let buffer = Buffer.alloc(0),
      authenticated = false;
    const clientNonce = randomBytes(32).toString("hex");
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new SafeError("daemon_request_timeout"));
    }, 35000);
    socket.once("connect", () =>
      socket.write(JSON.stringify({ clientNonce }) + "\n"),
    );
    socket.on("data", (chunk: Buffer) => {
      if (buffer.length + chunk.length > 512 * 1024) {
        socket.destroy();
        clearTimeout(timer);
        reject(new SafeError("response_too_large"));
        return;
      }
      buffer = Buffer.concat([buffer, chunk]);
      if (!authenticated) {
        const end = buffer.indexOf(10);
        if (end < 0) return;
        try {
          const hello = JSON.parse(
            buffer.subarray(0, end).toString(),
          ) as Record<string, unknown>;
          assert(
            nonce(hello.serverNonce) &&
              authorized(
                hello.proof,
                proof(secret, "server", clientNonce, hello.serverNonce),
              ),
            "daemon_identity_unverified",
          );
          authenticated = true;
          buffer = buffer.subarray(end + 1);
          socket.write(
            JSON.stringify({
              method,
              args,
              proof: proof(
                secret,
                "request",
                clientNonce,
                hello.serverNonce,
                canonical({ method, args }),
              ),
            }) + "\n",
          );
        } catch {
          clearTimeout(timer);
          socket.destroy();
          reject(new SafeError("daemon_identity_unverified"));
        }
      }
    });
    socket.once("error", () => {
      clearTimeout(timer);
      reject(new SafeError("daemon_unavailable"));
    });
    socket.once("end", () => {
      clearTimeout(timer);
      try {
        assert(authenticated, "daemon_identity_unverified");
        const value = JSON.parse(buffer.toString()) as {
          ok?: unknown;
          error?: unknown;
          result?: unknown;
        };
        if (value.ok === true) resolve(value.result);
        else
          reject(
            new SafeError(
              typeof value.error === "string" &&
              /^[a-z0-9_-]+$/.test(value.error)
                ? value.error
                : "daemon_failed",
            ),
          );
      } catch {
        reject(new SafeError("daemon_response_invalid"));
      }
    });
  });
}

export const CONTROL_PROTOCOL = "agents-team-control-v1";
export const PAGE_BYTES = 256 * 1024;
export type ControlOperation = "history" | "interactions" | "receipt" | "input" | "answer" | "drain" | "undrain" | "cancel" | "reconcile";
export interface EndpointRecord {
  controllerId: string;
  endpoint: string;
  revision: number;
  expiresAt: number;
  publicKey: string;
  signature: string;
}
export interface ControlGrant {
  protocol: typeof CONTROL_PROTOCOL;
  requestId: string;
  nonce: string;
  subject: string;
  teamId: string;
  projectId: string;
  runId: string;
  attemptId: string;
  operation: ControlOperation;
  expiresAt: number;
}
export function ordered(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(ordered).join(",")}]`;
  return `{${Object.keys(value).sort().map(k => `${JSON.stringify(k)}:${ordered((value as Record<string, unknown>)[k])}`).join(",")}}`;
}
export function encode64(value: Uint8Array): string {
  let text = "";
  for (const n of value) text += String.fromCharCode(n);
  return btoa(text).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
}
export function decode64(value: string): Uint8Array<ArrayBuffer> {
  if (!/^[A-Za-z0-9_-]{1,8192}$/.test(value)) throw new Error("invalid_encoding");
  const bytes = Uint8Array.from(atob(value.replaceAll("-", "+").replaceAll("_", "/")), c => c.charCodeAt(0));
  if (encode64(bytes) !== value) throw new Error("invalid_encoding");
  return bytes;
}
const utf8 = (value: unknown) => new TextEncoder().encode(ordered(value));
export async function digest(value: unknown): Promise<string> {
  return encode64(new Uint8Array(await crypto.subtle.digest("SHA-256", utf8(value))));
}
export function endpointFields(record: EndpointRecord) {
  return { controllerId: record.controllerId, endpoint: record.endpoint, revision: record.revision, expiresAt: record.expiresAt, publicKey: record.publicKey };
}
export function challenge(record: EndpointRecord, requestId: string, nonce: string) {
  return { protocol: CONTROL_PROTOCOL, purpose: "request-connection", record: endpointFields(record), requestId, nonce };
}
export async function verifySignature(publicKey: string, value: unknown, signature: string): Promise<boolean> {
  try {
    const key = await crypto.subtle.importKey("spki", decode64(publicKey), { name: "Ed25519" }, false, ["verify"]);
    return await crypto.subtle.verify("Ed25519", key, decode64(signature), utf8(value));
  } catch { return false; }
}
export async function verifyEndpoint(record: EndpointRecord, pinned: { controllerId: string; publicKey: string; revision: number }, localTest = false): Promise<void> {
  const fail = () => { throw new Error("endpoint_identity_rejected"); };
  if (!record || record.controllerId !== pinned.controllerId || record.publicKey !== pinned.publicKey || !Number.isSafeInteger(record.revision)
    || record.revision < pinned.revision || !Number.isSafeInteger(record.expiresAt) || record.expiresAt <= Date.now() || record.expiresAt > Date.now() + 120_000) fail();
  let url: URL;
  try { url = new URL(record.endpoint); } catch { return fail(); }
  if (url.username || url.password || url.pathname !== "/" || url.search || url.hash || (url.protocol !== "https:" && !(localTest && url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname)))) fail();
  if (!await verifySignature(pinned.publicKey, endpointFields(record), record.signature)) fail();
}
export async function signGrant(secret: string, grant: ControlGrant): Promise<string> {
  const data = utf8(grant), key = await crypto.subtle.importKey("raw", decode64(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return `${encode64(data)}.${encode64(new Uint8Array(await crypto.subtle.sign("HMAC", key, data)))}`;
}
export async function verifyGrant(secret: string, token: string): Promise<ControlGrant> {
  if (typeof token !== "string" || token.length > 8192) throw new Error("control_unauthorized");
  const [body, signature, extra] = token.split(".");
  if (!body || !signature || extra) throw new Error("control_unauthorized");
  try {
    const key = await crypto.subtle.importKey("raw", decode64(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
    if (!await crypto.subtle.verify("HMAC", key, decode64(signature), decode64(body))) throw new Error();
    const grant = JSON.parse(new TextDecoder().decode(decode64(body))) as ControlGrant;
    if (grant.protocol !== CONTROL_PROTOCOL || !Number.isSafeInteger(grant.expiresAt) || grant.expiresAt <= Date.now() || grant.expiresAt > Date.now() + 12_000
      || !["history", "interactions", "receipt", "input", "answer", "drain", "undrain", "cancel", "reconcile"].includes(grant.operation)
      || ![grant.requestId, grant.nonce, grant.subject, grant.teamId, grant.projectId].every(x => typeof x === "string" && x.length > 0 && x.length <= 256)
      || ![grant.runId, grant.attemptId].every(x => typeof x === "string" && x.length <= 256)) throw new Error();
    return grant;
  } catch { throw new Error("control_unauthorized"); }
}

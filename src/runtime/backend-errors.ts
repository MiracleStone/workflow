export function backendFailure(value: unknown): string {
  const visited = new Set<object>();
  function status(input: unknown, depth: number): number | undefined {
    if (!input || typeof input !== "object" || depth > 5 || visited.has(input)) return;
    visited.add(input);
    const item = input as Record<string, unknown>;
    for (const key of ["status", "statusCode"]) {
      const code = Number(item[key]); if ([401, 402, 403, 429].includes(code)) return code;
    }
    for (const key of ["errorMessage", "message"]) {
      const text = item[key];
      if (typeof text === "string") {
        const match = text.match(/^(?:Error:\s*)?(?:HTTP\s*)?(401|402|403|429)\b/i)
          ?? text.match(/\bstatus(?:\s+code)?[\s:=]+(401|402|403|429)\b/i);
        if (match) return Number(match[1]);
      }
    }
    for (const key of ["response", "error", "data", "cause"]) { const code = status(item[key], depth + 1); if (code) return code; }
  }
  const code = status(value, 0);
  return code === 401 || code === 403 ? "provider_authentication" : code === 402 || code === 429 ? "provider_rate_limit" : "native_execution_failed";
}

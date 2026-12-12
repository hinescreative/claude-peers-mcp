import { join } from "node:path";
import { homedir } from "node:os";
import { readFileSync } from "node:fs";
import type { RequestKey } from "./source.ts";

// Destinations come from local operator configuration, never from a tool argument.
// The remote command uses an installed, fixed reader. No source code on stdin.
export function readerCommand(host: string, windows: boolean, arg?: string) {
  if (
    !/^[a-z0-9][a-z0-9_-]{0,47}$/i.test(host) ||
    (arg && !/^[a-zA-Z0-9_-]{1,7000}$/.test(arg))
  )
    throw Error("Invalid reader destination");
  const tail = arg ? [arg] : [];
  if (host === "local")
    return [process.execPath, join(import.meta.dir, "reader.ts"), ...tail];
  const remote = windows
    ? ["bun", "setup/mcp-servers/claude-peers-mcp/receipts/reader.ts"]
    : [".bun/bin/bun", "mcp-servers/claude-peers-mcp/receipts/reader.ts"];
  const client =
    process.platform === "win32"
      ? join(homedir(), ".local/bin/fssh.cmd")
      : join(homedir(), ".local/bin/fssh");
  return [client, host, ...remote, ...tail];
}

// Only fixed diagnostic categories cross the process boundary into logs.
export function readerFailure(text: string): string {
  if (
    /could not resolve hostname|name or service not known|getaddrinfo/i.test(
      text,
    )
  )
    return "name resolution";
  if (/connection timed out|operation timed out/i.test(text))
    return "connection timeout";
  if (/no route to host|network is unreachable/i.test(text))
    return "network unreachable";
  if (/connection refused/i.test(text)) return "connection refused";
  if (/host key verification failed/i.test(text)) return "host key rejected";
  if (/permission denied|authentication failed/i.test(text))
    return "access denied";
  if (/database is locked|SQLITE_BUSY/i.test(text)) return "T3 database busy";
  if (/no such (column|table)/i.test(text)) return "T3 schema mismatch";
  if (/no such file|cannot find module|not found|ENOENT/i.test(text))
    return "missing reader, runtime or T3 data";
  return "";
}

export function route(env: string, local: string) {
  if (env === local) return { host: "local", windows: false };
  const config = JSON.parse(
    readFileSync(join(homedir(), ".config/claude-peers/readers.json"), "utf8"),
  );
  if (
    !Object.hasOwn(config, env) ||
    typeof config[env].host !== "string" ||
    config[env].host === "local"
  )
    throw Error("Unconfigured destination");
  return { host: config[env].host, windows: config[env].windows === true };
}

export async function lookup(
  key: RequestKey & { env: string },
  local: string,
  timeout = 4000,
) {
  const { host, windows } = route(key.env, local);
  const arg = Buffer.from(JSON.stringify(key)).toString("base64url");
  const child = Bun.spawn(readerCommand(host, windows, arg), {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "ignore",
  });
  const timer = setTimeout(() => child.kill(), timeout);
  try {
    const body = await new Response(child.stdout).text();
    if ((await child.exited) || !body) throw Error("No matching answer");
    const result = JSON.parse(body);
    if (
      result.env !== key.env ||
      result.run !== key.run ||
      result.message !== key.message
    )
      throw Error("Wrong request");
    if (result.failed === true && key.answer === undefined)
      return { failed: true as const };
    if (
      !result.answer ||
      (key.answer && key.answer !== result.answer) ||
      typeof result.text !== "string" ||
      !result.text.trim()
    )
      throw Error("Wrong answer");
    return { answer: result.answer as string, text: result.text as string };
  } finally {
    clearTimeout(timer);
  }
}

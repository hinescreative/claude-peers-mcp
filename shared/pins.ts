import { Database } from "bun:sqlite";
import { readFileSync, readlinkSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import { defaultPinsPath, defaultT3StatePath, readPins, resolvePin, sleep, toPin, type Pin } from "./core.ts";

export {
  defaultPinsPath,
  defaultT3StatePath,
  readPins,
  resolvePin,
  t3ThreadForSession,
  type Pin,
} from "./core.ts";

export function parsePPid(status: string): number | undefined {
  const m = /^PPid:[ \t]+(\d+)$/m.exec(status);
  if (!m) return undefined;
  const n = Number(m[1]);
  return Number.isSafeInteger(n) && n > 1 ? n : undefined;
}

function readProcInfo(pid: number): { exe: string; status: string } | undefined {
  if (!Number.isSafeInteger(pid) || pid <= 1) return undefined;
  try {
    const dir = join("/proc", String(pid));
    return {
      exe: readlinkSync(join(dir, "exe")),
      status: readFileSync(join(dir, "status"), "utf8"),
    };
  } catch {
    return undefined;
  }
}

export function matchesAgentParent(exe: string, status: string, serverPid: number): boolean {
  const ppid = parsePPid(status);
  return basename(exe) === "agy" && Number.isSafeInteger(serverPid) && serverPid > 1 && ppid === serverPid;
}

// T3 Code desktop launches provider ACP workers via a same-binary
// NodeChildProcessProxy helper (serverPid -> proxyPid -> agy -> MCP).
export function matchesAgentParentViaProxy(
  agentExe: string,
  agentStatus: string,
  proxyExe: string,
  proxyStatus: string,
  serverExe: string,
  serverPid: number,
): boolean {
  if (basename(agentExe) !== "agy" || !serverExe || proxyExe !== serverExe) return false;
  const proxyPid = parsePPid(agentStatus);
  const proxyParentPid = parsePPid(proxyStatus);
  return Boolean(proxyPid && Number.isSafeInteger(serverPid) && serverPid > 1 && proxyParentPid === serverPid);
}

// A T3 shell or nested tool can inherit the thread ID. Only a direct Linux
// Antigravity MCP launch (directly under serverPid or via its same-binary
// child proxy) is in scope. Unknown parents keep the existing fallback.
export function directAntigravityParent(dbPath: string, parentPid = process.ppid): boolean {
  if (process.platform !== "linux" || parentPid <= 1) return false;
  try {
    const runtime = JSON.parse(readFileSync(join(dirname(dbPath), "server-runtime.json"), "utf8"));
    const serverPid = runtime.pid;
    const parent = readProcInfo(parentPid);
    if (!parent) return false;
    if (matchesAgentParent(parent.exe, parent.status, serverPid)) return true;
    const proxyPid = parsePPid(parent.status);
    if (!proxyPid || !Number.isSafeInteger(serverPid) || serverPid <= 1) return false;
    const proxy = readProcInfo(proxyPid);
    const server = readProcInfo(serverPid);
    if (!proxy || !server) return false;
    return matchesAgentParentViaProxy(parent.exe, parent.status, proxy.exe, proxy.status, server.exe, serverPid);
  } catch {
    return false;
  }
}

function activeAntigravityThread(dbPath: string, thread: string): boolean {
  let db: Database | undefined;
  try {
    db = new Database(dbPath, { readonly: true });
    const row = db
      .query(
        `
      SELECT 1 FROM orchestration_v2_projection_threads t
      JOIN orchestration_v2_projection_provider_threads p
        ON p.thread_id=t.thread_id AND p.provider_thread_id=t.active_provider_thread_id
      JOIN orchestration_v2_projection_runs r
        ON r.thread_id=t.thread_id AND r.provider_thread_id=p.provider_thread_id
      JOIN orchestration_v2_projection_provider_sessions owner
        ON owner.thread_id=t.thread_id AND owner.provider_session_id=p.provider_session_id
      WHERE t.thread_id=? AND t.archived_at IS NULL AND t.deleted_at IS NULL
        AND json_extract(t.payload_json, '$.lineage.parentThreadId') IS NULL
        AND p.provider='antigravity' AND r.provider='antigravity' AND owner.provider='antigravity'
        AND p.status='active' AND owner.status='ready' AND r.status IN ('starting','running','waiting')
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs other
          WHERE other.thread_id=t.thread_id AND other.provider_thread_id IS NOT p.provider_thread_id
            AND other.status IN ('preparing','starting','running','waiting')
        )
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_provider_sessions s
          WHERE s.thread_id=t.thread_id AND s.provider_session_id<>p.provider_session_id
            AND s.status NOT IN ('stopped','failed')
        )
      LIMIT 1`,
      )
      .get(thread);
    return !!row;
  } catch {
    return false;
  } finally {
    db?.close();
  }
}

// Only server.ts uses this path. A known Claude session still uses the native
// session pin first, then its persisted session-to-thread mapping.
export async function resolveServerPin(
  publisher: boolean,
  env: NodeJS.ProcessEnv = process.env,
  directParent: (dbPath: string) => boolean = directAntigravityParent,
  waitMs = 5000,
): Promise<Pin | undefined> {
  if (!publisher || env.CLAUDE_PEER_ID) return;
  const pinsPath = env.CLAUDE_PEERS_PINS_FILE ?? defaultPinsPath();
  if (env.CLAUDE_CODE_SESSION_ID) {
    return resolvePin({ sessionId: env.CLAUDE_CODE_SESSION_ID, pinsPath, t3StatePath: env.CLAUDE_PEERS_T3_STATE_DB, waitMs });
  }
  const thread = env.T3CODE_THREAD_ID;
  if (env.PEERS_T3_MANAGED !== "1" || env.CODEX_PEER_ID || !thread || !/^mcp:launch:[a-f0-9]{64}$/.test(thread)) return;
  const pins = readPins(pinsPath);
  if (!Object.hasOwn(pins, thread)) return;
  const pin = toPin(thread, pins[thread]);
  if (!pin) return;
  const dbPath =
    env.CLAUDE_PEERS_T3_STATE_DB ??
    (env.T3CODE_HOME ? join(env.T3CODE_HOME, "userdata", "statev2.sqlite") : defaultT3StatePath());
  // T3 can publish the active session after MCP initialization. Never accept
  // a stale provider mapping or infer the thread from a working directory.
  const deadline = Date.now() + waitMs;
  while (directParent(dbPath)) {
    if (activeAntigravityThread(dbPath, thread)) return pin;
    if (Date.now() >= deadline) return;
    await sleep(250);
  }
}

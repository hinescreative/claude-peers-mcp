import { createHash, timingSafeEqual } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { Database } from "bun:sqlite";
import type { Peer } from "./types.ts";

// --- Runtime & Cross-Platform Helpers ---

export type ClaudePeersEnv = {
  CLAUDE_PEERS_BROKER_URL?: string;
  CLAUDE_PEERS_TOKEN?: string;
  CLAUDE_PEERS_MACHINE?: string;
  CLAUDE_PEERS_ADMIN_TOKEN?: string;
};

/**
 * Resolve the user's home directory reliably across POSIX and native Windows.
 */
export function userHome(): string {
  return process.env.HOME || process.env.USERPROFILE || homedir();
}

export function parseIntervalMs(value: unknown, fallback: number): number {
  const parsed = typeof value === "number" ? value : Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : fallback;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Check whether a local PID is alive without spawning a subprocess.
 * Treats EPERM as alive (owned by another user/elevation context).
 */
export function pidAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException)?.code === "EPERM";
  }
}

/**
 * Pure predicate checking whether a recorded parent PID has changed.
 */
export function parentDiedOrChanged(startParentPid: number, currentParentPid?: number): boolean {
  if (!startParentPid || startParentPid === 1) return false;
  if (currentParentPid === undefined) return false;
  return Number.isInteger(currentParentPid) && currentParentPid > 0 && currentParentPid !== startParentPid;
}

/**
 * Detect whether this server's starting parent process has exited or reparented.
 */
export function parentProcessChanged(startParentPid: number): boolean {
  if (!startParentPid || startParentPid === 1) return false;
  if (process.platform === "win32") {
    return !pidAlive(startParentPid);
  }
  try {
    const proc = Bun.spawnSync(["ps", "-o", "ppid=", "-p", String(process.pid)]);
    const out = new TextDecoder().decode(proc.stdout).trim();
    if (!proc.success || out === "") return false;
    return parentDiedOrChanged(startParentPid, Number(out));
  } catch {
    return false;
  }
}

/**
 * Detect the controlling TTY of the parent process on POSIX. Always null on Windows.
 */
export function getTty(): string | null {
  if (process.platform === "win32") return null;
  try {
    const ppid = process.ppid;
    if (!ppid) return null;
    const proc = Bun.spawnSync(["ps", "-o", "tty=", "-p", String(ppid)]);
    if (!proc.success) return null;
    const tty = new TextDecoder().decode(proc.stdout).trim();
    return tty && tty !== "?" && tty !== "??" ? tty : null;
  } catch {
    return null;
  }
}

/**
 * Resolve the git repository top-level directory for cwd, or null if not in a repo.
 */
export async function getGitRoot(cwd: string): Promise<string | null> {
  try {
    const proc = Bun.spawn(["git", "rev-parse", "--show-toplevel"], {
      cwd,
      stdout: "pipe",
      stderr: "ignore",
    });
    const text = await new Response(proc.stdout).text();
    const code = await proc.exited;
    return code === 0 ? text.trim() : null;
  } catch {
    return null;
  }
}

/**
 * Load inherited claude-peers broker env vars from ~/.mcp.json or ~/.claude.json.
 */
export async function loadClaudePeersEnv(): Promise<ClaudePeersEnv> {
  const home = userHome();
  for (const path of [join(home, ".mcp.json"), join(home, ".claude.json")]) {
    try {
      const file = Bun.file(path);
      if (!(await file.exists())) continue;
      const parsed = JSON.parse(await file.text()) as {
        mcpServers?: Record<string, { env?: ClaudePeersEnv }>;
        mcp_servers?: Record<string, { env?: ClaudePeersEnv }>;
      };
      const mcpServers = parsed.mcpServers ?? parsed.mcp_servers ?? {};
      const env = mcpServers["claude-peers"]?.env;
      if (env && typeof env === "object") return env;
    } catch {
      // Ignore malformed or unavailable config files.
    }
  }
  return {};
}

// --- Auth & Bounded JSON Body Helpers ---

export class BodyError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export function hashToken(token: string): Buffer {
  return createHash("sha256").update(token).digest();
}

export function constantTimeTokenEqual(candidate: string, expected: string): boolean {
  if (!expected) return false;
  return timingSafeEqual(hashToken(candidate), hashToken(expected));
}

export function extractBearer(header: string | null): string | null {
  return header?.startsWith("Bearer ") ? header.slice(7) : null;
}

export function checkBearerHeader(header: string | null, expectedToken: string): boolean {
  const bearer = extractBearer(header);
  return bearer !== null && constantTimeTokenEqual(bearer, expectedToken);
}

export function matchesAnyTokenHash(candidate: string, hashes: readonly Buffer[]): boolean {
  const digest = hashToken(candidate);
  let matched = 0;
  for (const tokenHash of hashes) {
    matched |= Number(timingSafeEqual(digest, tokenHash));
  }
  return matched !== 0;
}

export async function readLimitedJson(req: Request, maxBytes = 256 * 1024): Promise<unknown> {
  const clHeader = req.headers.get("content-length");
  if (clHeader !== null) {
    const contentLength = Number(clHeader);
    if (Number.isFinite(contentLength) && contentLength > maxBytes) {
      throw new BodyError(413, "payload too large");
    }
  }

  let bytes: Uint8Array;
  if (req.body) {
    const reader = req.body.getReader();
    const chunks: Uint8Array[] = [];
    let total = 0;
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        if (total > maxBytes) {
          await reader.cancel().catch(() => {});
          throw new BodyError(413, "payload too large");
        }
        chunks.push(value);
      }
    }
    bytes = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.byteLength;
    }
  } else {
    const buf = new Uint8Array(await req.arrayBuffer());
    if (buf.byteLength > maxBytes) {
      throw new BodyError(413, "payload too large");
    }
    bytes = buf;
  }

  const text = new TextDecoder().decode(bytes);
  try {
    return JSON.parse(text);
  } catch {
    throw new BodyError(400, "invalid JSON");
  }
}

// --- Peer Identity & Formatting ---

export const PEER_ID_RE = /^[a-zA-Z0-9_-]{3,64}$/;

export function cwdBasename(cwd: string): string {
  return cwd.split(/[\\/]/).filter(Boolean).pop() || "home";
}

export function shortTty(tty: string | null): string {
  if (!tty) return "no-tty";
  const digits = tty.match(/(\d+)$/)?.[1];
  return digits ? digits.padStart(3, "0") : tty.replace(/[^a-zA-Z0-9_-]/g, "-");
}

export function stablePeerId(machine: string, cwd: string, tty: string | null): string {
  return `${machine}-${cwdBasename(cwd)}-${shortTty(tty)}`
    .replace(/[^a-zA-Z0-9_-]/g, "-")
    .slice(0, 64);
}

export function defaultNickname(machine: string, cwd: string, tty: string | null): string {
  return `${machine}:${cwdBasename(cwd)}:${shortTty(tty)}`.slice(0, 64);
}

export function parseOptionalInt(value: unknown): number | null {
  if (value === null || value === undefined || value === "") return null;
  const num = typeof value === "number" ? value : Number(value);
  return Number.isInteger(num) && num >= 0 ? num : null;
}

export function formatContext(peer: Pick<Peer, "context_window" | "context_used" | "context_note">): string {
  const note = peer.context_note ? ` (${peer.context_note})` : "";
  if (peer.context_window && peer.context_used !== null && peer.context_used !== undefined) {
    return `${peer.context_used}/${peer.context_window} tokens${note}`;
  }
  if (peer.context_window) {
    return `${peer.context_window} token window${note}`;
  }
  return peer.context_note || "unknown";
}

// --- Pinned Peer IDs ---

export type Pin = { id: string; nickname?: string; key: string };

const PIN_ID_RE = /^[a-zA-Z0-9_-]{1,64}$/;
const PIN_UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function defaultPinsPath(home = userHome()): string {
  return process.env.CLAUDE_PEERS_PINS_FILE ?? join(home, ".claude-peers", "pinned-ids.json");
}

export function defaultT3StatePath(home = userHome()): string {
  return process.env.CLAUDE_PEERS_T3_STATE_DB ?? join(home, ".t3", "userdata", "statev2.sqlite");
}

export function readPins(path: string): Record<string, unknown> {
  try {
    const pins = JSON.parse(readFileSync(path, "utf8"));
    return pins && typeof pins === "object" && !Array.isArray(pins) ? pins : {};
  } catch {
    return {};
  }
}

export function toPin(key: string, value: unknown): Pin | undefined {
  if (typeof value === "string") return PIN_ID_RE.test(value) ? { id: value, key } : undefined;
  if (value && typeof value === "object") {
    const { id, nickname } = value as { id?: unknown; nickname?: unknown };
    if (typeof id !== "string" || !PIN_ID_RE.test(id)) return undefined;
    const nick = typeof nickname === "string" && nickname.trim() ? nickname.trim().slice(0, 64) : undefined;
    return { id, key, ...(nick ? { nickname: nick } : {}) };
  }
  return undefined;
}

export function t3ThreadForSession(dbPath: string, sessionId: string): string | undefined {
  if (!existsSync(dbPath)) return undefined;
  let db: Database | undefined;
  try {
    db = new Database(dbPath, { readonly: true });
    const row = db
      .query(
        `SELECT thread_id FROM orchestration_v2_projection_provider_threads
          WHERE json_extract(payload_json, '$.nativeThreadRef.nativeId') = ?
          ORDER BY updated_at DESC LIMIT 1`,
      )
      .get(sessionId) as { thread_id?: string } | null;
    return typeof row?.thread_id === "string" ? row.thread_id : undefined;
  } catch {
    return undefined;
  } finally {
    db?.close();
  }
}

export type ResolveOptions = {
  sessionId?: string;
  pinsPath?: string;
  t3StatePath?: string;
  waitMs?: number;
  stepMs?: number;
};

export async function resolvePin(opts: ResolveOptions = {}): Promise<Pin | undefined> {
  const sessionId = opts.sessionId ?? process.env.CLAUDE_CODE_SESSION_ID;
  if (!sessionId) return undefined;
  const pins = readPins(opts.pinsPath ?? defaultPinsPath());
  if (sessionId in pins) {
    const pin = toPin(sessionId, pins[sessionId]);
    if (pin) return pin;
  }
  const hasThreadKeys = Object.keys(pins).some((k) => k !== sessionId && !PIN_UUID_RE.test(k));
  if (!hasThreadKeys) return undefined;
  const dbPath = opts.t3StatePath ?? defaultT3StatePath();
  if (!existsSync(dbPath)) return undefined;
  const deadline = Date.now() + (opts.waitMs ?? 5000);
  for (;;) {
    const thread = t3ThreadForSession(dbPath, sessionId);
    if (thread) return thread in pins ? toPin(thread, pins[thread]) : undefined;
    if (Date.now() >= deadline) return undefined;
    await sleep(opts.stepMs ?? 250);
  }
}

// --- Auto-Summary ---

export async function generateSummary(context: {
  cwd: string;
  git_root: string | null;
  git_branch?: string | null;
  recent_files?: string[];
}): Promise<string | null> {
  const apiKey = process.env.OPENAI_API_KEY;
  if (!apiKey) return null;

  const parts = [`Working directory: ${context.cwd}`];
  if (context.git_root) parts.push(`Git repo root: ${context.git_root}`);
  if (context.git_branch) parts.push(`Branch: ${context.git_branch}`);
  if (context.recent_files?.length) parts.push(`Recently modified files: ${context.recent_files.join(", ")}`);

  try {
    const res = await fetch("https://api.openai.com/v1/chat/completions", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${apiKey}`,
      },
      body: JSON.stringify({
        model: "gpt-5.4-nano",
        messages: [
          {
            role: "system",
            content:
              "You generate brief summaries of what a developer is working on based on their project context. Respond with exactly 1-2 sentences, no more. Be specific about the project name and likely task.",
          },
          {
            role: "user",
            content: `Based on this context, what is this developer likely working on?\n\n${parts.join("\n")}`,
          },
        ],
        max_tokens: 100,
        temperature: 0.3,
      }),
      signal: AbortSignal.timeout(5000),
    });
    if (!res.ok) return null;
    const data = (await res.json()) as { choices: Array<{ message: { content: string } }> };
    return data.choices[0]?.message?.content?.trim() ?? null;
  } catch {
    return null;
  }
}

export async function getGitBranch(cwd: string): Promise<string | null> {
  try {
    const proc = Bun.spawn(["git", "rev-parse", "--abbrev-ref", "HEAD"], {
      cwd,
      stdout: "pipe",
      stderr: "ignore",
    });
    const text = await new Response(proc.stdout).text();
    return (await proc.exited) === 0 ? text.trim() : null;
  } catch {
    return null;
  }
}

export async function getRecentFiles(cwd: string, limit = 10): Promise<string[]> {
  try {
    const diffProc = Bun.spawn(["git", "diff", "--name-only", "HEAD"], {
      cwd,
      stdout: "pipe",
      stderr: "ignore",
    });
    const diffText = await new Response(diffProc.stdout).text();
    await diffProc.exited;

    const files = diffText.trim().split("\n").filter(Boolean);
    if (files.length >= limit) return files.slice(0, limit);

    const logProc = Bun.spawn(["git", "log", "--oneline", "--name-only", "-5", "--format="], {
      cwd,
      stdout: "pipe",
      stderr: "ignore",
    });
    const logText = await new Response(logProc.stdout).text();
    await logProc.exited;

    const logFiles = logText.trim().split("\n").filter(Boolean);
    return [...new Set([...files, ...logFiles])].slice(0, limit);
  } catch {
    return [];
  }
}

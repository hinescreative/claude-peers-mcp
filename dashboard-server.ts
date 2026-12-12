#!/usr/bin/env bun
/**
 * Local operator dashboard for claude-peers.
 *
 * Intended origin: tailnet or localhost -> this process -> broker HTTP API.
 * The browser never sees CLAUDE_PEERS_TOKEN / CLAUDE_PEERS_ADMIN_TOKEN. Does not proxy /purge.
 */

import { execFile } from "node:child_process";
import { readReport } from "./receipts/report.ts";
import { readFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { extname, normalize, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { BodyError, constantTimeTokenEqual, extractBearer } from "./shared/core.ts";
import type { Peer } from "./shared/types.ts";

const execFileAsync = promisify(execFile);
const TAILSCALE_CANDIDATES = [
  process.env.TAILSCALE_BIN,
  "tailscale",
  "/usr/bin/tailscale",
  "/opt/homebrew/bin/tailscale",
  "/usr/local/bin/tailscale",
  "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
].filter((p): p is string => Boolean(p));

const DASHBOARD_PORT = parseInt(process.env.CLAUDE_PEERS_DASHBOARD_PORT ?? "8799", 10);
const DASHBOARD_HOST = process.env.CLAUDE_PEERS_DASHBOARD_HOST ?? "127.0.0.1";
const BROKER_PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const BROKER_URL = process.env.CLAUDE_PEERS_BROKER_URL ?? `http://127.0.0.1:${BROKER_PORT}`;
const AUTH_TOKEN = process.env.CLAUDE_PEERS_ADMIN_TOKEN ?? process.env.CLAUDE_PEERS_TOKEN ?? "";
const DASHBOARD_TOKEN = process.env.CLAUDE_PEERS_DASHBOARD_TOKEN ?? "";
const CF_ACCESS_TEAM_DOMAIN = process.env.CLAUDE_PEERS_CF_ACCESS_TEAM_DOMAIN ?? "";
const CF_ACCESS_AUD = process.env.CLAUDE_PEERS_CF_ACCESS_AUD ?? "";
const DEFAULT_CWD = process.env.CLAUDE_PEERS_DASHBOARD_CWD ?? process.cwd();
const DEFAULT_GIT_ROOT = process.env.CLAUDE_PEERS_DASHBOARD_GIT_ROOT ?? DEFAULT_CWD;
const DEFAULT_MACHINE = process.env.CLAUDE_PEERS_MACHINE ?? "mac";
const DASHBOARD_PEER_ID = process.env.CLAUDE_PEERS_DASHBOARD_PEER_ID ?? "dashboard";
const DASHBOARD_DIR = resolve(fileURLToPath(new URL("./dashboard", import.meta.url)));
const MAX_BODY_BYTES = 256 * 1024;
const DASHBOARD_ALLOWED_EMAILS = new Set(
  (process.env.CLAUDE_PEERS_DASHBOARD_ALLOWED_EMAILS ?? "")
    .split(",")
    .map((email) => email.trim().toLowerCase())
    .filter(Boolean),
);

function send(res: ServerResponse, status: number, body: string, type = "text/plain; charset=utf-8") {
  res.writeHead(status, { "Content-Type": type });
  res.end(body);
}

function sendJson(res: ServerResponse, status: number, body: unknown) {
  send(res, status, JSON.stringify(body), "application/json; charset=utf-8");
}

function authHeaders(): Record<string, string> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (AUTH_TOKEN) headers.Authorization = `Bearer ${AUTH_TOKEN}`;
  return headers;
}

async function brokerFetch<T>(path: string, body?: unknown): Promise<T> {
  const res = await fetch(`${BROKER_URL}${path}`, {
    method: body === undefined ? "GET" : "POST",
    headers: authHeaders(),
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(5000),
  });
  const text = await res.text();
  let parsed: unknown = null;
  try {
    parsed = text ? JSON.parse(text) : null;
  } catch {
    parsed = null;
  }
  if (!res.ok) {
    throw new BrokerProxyError(res.status, `Broker ${path} failed: ${res.status} ${text}`, parsed);
  }
  if (parsed === null && text.trim() !== "null") {
    throw new BrokerProxyError(502, `Broker ${path} returned non-JSON`);
  }
  return parsed as T;
}

class BrokerProxyError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly payload: unknown = null,
  ) {
    super(message);
  }
}

function sendProxyError(res: ServerResponse, e: unknown) {
  if (e instanceof BrokerProxyError) {
    if (e.payload && typeof e.payload === "object") {
      sendJson(res, e.status, e.payload);
      return;
    }
    sendJson(res, e.status, { error: e.message });
    return;
  }
  sendJson(res, 502, { error: e instanceof Error ? e.message : String(e) });
}

async function handleSseProxy(req: IncomingMessage, res: ServerResponse) {
  const ac = new AbortController();
  const connectTimer = setTimeout(() => ac.abort(), 5000);
  const abort = () => {
    clearTimeout(connectTimer);
    if (!ac.signal.aborted) ac.abort();
  };
  req.on("close", abort);
  res.on("close", abort);

  const headers: Record<string, string> = { Accept: "text/event-stream" };
  if (AUTH_TOKEN) headers.Authorization = `Bearer ${AUTH_TOKEN}`;

  let upstream: Response;
  try {
    upstream = await fetch(`${BROKER_URL}/events`, {
      method: "GET",
      headers,
      signal: ac.signal,
    });
    clearTimeout(connectTimer);
  } catch (e) {
    clearTimeout(connectTimer);
    if (ac.signal.aborted || res.writableEnded) return;
    res.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.end(`event: unsupported\ndata: ${JSON.stringify({ supported: false, error: e instanceof Error ? e.message : String(e) })}\n\n`);
    return;
  }

  const contentType = upstream.headers.get("content-type") ?? "";
  if (!upstream.ok || !contentType.includes("text/event-stream") || !upstream.body) {
    try {
      await upstream.body?.cancel();
    } catch {}
    res.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.end(`event: unsupported\ndata: ${JSON.stringify({ supported: false, status: upstream.status })}\n\n`);
    return;
  }

  res.writeHead(200, {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-cache, no-transform",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no",
  });
  res.flushHeaders?.();

  const reader = upstream.body.getReader();
  try {
    while (!ac.signal.aborted && !res.writableEnded) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value && !res.writableEnded) {
        res.write(Buffer.from(value));
      }
    }
  } catch {
    // Client disconnect or upstream stream closed.
  } finally {
    try {
      await reader.cancel();
    } catch {}
    if (!res.writableEnded) res.end();
  }
}

async function readBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const clHeader = req.headers["content-length"];
  if (clHeader !== undefined) {
    const contentLength = Number(clHeader);
    if (Number.isFinite(contentLength) && contentLength > MAX_BODY_BYTES) {
      throw new BodyError(413, "payload too large");
    }
  }
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.from(chunk);
    total += buf.byteLength;
    if (total > MAX_BODY_BYTES) {
      throw new BodyError(413, "payload too large");
    }
    chunks.push(buf);
  }
  const text = Buffer.concat(chunks).toString("utf8");
  if (!text) return {};
  try {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    throw new BodyError(400, "invalid JSON");
  }
}

export function isSafeDashboardPath(pathname: string, baseDir = DASHBOARD_DIR): boolean {
  const rel = pathname === "/" ? "index.html" : normalize(pathname.replace(/^\/+/, ""));
  if (rel.startsWith("..") || rel.includes("\0")) return false;
  const resolvedBase = resolve(baseDir);
  const resolvedTarget = resolve(resolvedBase, rel);
  return resolvedTarget === resolvedBase || resolvedTarget.startsWith(resolvedBase + sep);
}

function getRequestHeader(req: Request | IncomingMessage, name: string): string | null {
  const target = name.toLowerCase();
  if (req instanceof Request) {
    return req.headers.get(target);
  }
  const val = req.headers[target];
  return Array.isArray(val) ? (val[0] ?? null) : (val ?? null);
}

function decodeBase64Url(input: string): Uint8Array {
  const padded = input.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (input.length % 4)) % 4);
  return Buffer.from(padded, "base64");
}

type JwkKey = Record<string, unknown> & { kid?: string };
let cachedJwks: { keys: JwkKey[]; fetchedAt: number } | null = null;

async function fetchCfJwks(teamDomain: string, forceRefresh = false): Promise<JwkKey[]> {
  const now = Date.now();
  if (!forceRefresh && cachedJwks && now - cachedJwks.fetchedAt < 5 * 60_000) {
    return cachedJwks.keys;
  }
  const url = `https://${teamDomain}.cloudflareaccess.com/cdn-cgi/access/certs`;
  const res = await fetch(url, { signal: AbortSignal.timeout(5000) });
  if (!res.ok) throw new Error(`Cloudflare JWKS fetch failed: ${res.status}`);
  const data = (await res.json()) as { keys?: JwkKey[] };
  const keys = Array.isArray(data.keys) ? data.keys : [];
  cachedJwks = { keys, fetchedAt: now };
  return keys;
}

async function verifyCfJwt(
  token: string,
  teamDomain: string,
  expectedAud: string,
): Promise<{ email: string | null }> {
  const parts = token.split(".");
  if (parts.length !== 3) throw new Error("malformed JWT");
  const [headerB64, payloadB64, sigB64] = parts;
  if (!headerB64 || !payloadB64 || !sigB64) throw new Error("malformed JWT");

  const header = JSON.parse(Buffer.from(decodeBase64Url(headerB64)).toString("utf8")) as {
    alg?: string;
    kid?: string;
  };
  if (header.alg !== "RS256" || typeof header.kid !== "string") {
    throw new Error("unsupported JWT algorithm or missing kid");
  }

  let keys = await fetchCfJwks(teamDomain, false);
  let jwk = keys.find((k) => k.kid === header.kid);
  if (!jwk) {
    keys = await fetchCfJwks(teamDomain, true);
    jwk = keys.find((k) => k.kid === header.kid);
  }
  if (!jwk) throw new Error("unknown Cloudflare Access signing key");

  const cryptoKey = await crypto.subtle.importKey(
    "jwk",
    jwk as any,
    { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
    false,
    ["verify"],
  );
  const signedData = new TextEncoder().encode(`${headerB64}.${payloadB64}`);
  const sigBytes = decodeBase64Url(sigB64);
  const valid = await crypto.subtle.verify(
    "RSASSA-PKCS1-v1_5",
    cryptoKey,
    sigBytes as any,
    signedData as any,
  );
  if (!valid) throw new Error("invalid JWT signature");

  const payload = JSON.parse(Buffer.from(decodeBase64Url(payloadB64)).toString("utf8")) as {
    aud?: string | string[];
    exp?: number;
    nbf?: number;
    email?: string;
  };
  const nowSec = Math.floor(Date.now() / 1000);
  if (typeof payload.exp !== "number" || payload.exp <= nowSec - 60) {
    throw new Error("expired JWT");
  }
  if (payload.nbf !== undefined && (typeof payload.nbf !== "number" || payload.nbf > nowSec + 60)) {
    throw new Error("JWT not yet valid");
  }
  const audOk = Array.isArray(payload.aud)
    ? payload.aud.includes(expectedAud)
    : payload.aud === expectedAud;
  if (!audOk) throw new Error("JWT audience mismatch");

  return { email: typeof payload.email === "string" ? payload.email.toLowerCase() : null };
}

export async function verifyAccessRequest(
  req: Request | IncomingMessage,
  opts: {
    dashboardToken?: string;
    cfTeamDomain?: string;
    cfAud?: string;
    allowedEmails?: Set<string>;
  } = {},
): Promise<{ ok: true; email: string | null } | { ok: false; status: number; error: string }> {
  const dashToken = opts.dashboardToken ?? DASHBOARD_TOKEN;
  const cfTeam = opts.cfTeamDomain ?? CF_ACCESS_TEAM_DOMAIN;
  const cfAud = opts.cfAud ?? CF_ACCESS_AUD;
  const allowed = opts.allowedEmails ?? DASHBOARD_ALLOWED_EMAILS;

  if (dashToken) {
    const bearer = extractBearer(getRequestHeader(req, "Authorization"));
    const headerTok = getRequestHeader(req, "X-Dashboard-Token") ?? "";
    if (
      (bearer !== null && constantTimeTokenEqual(bearer, dashToken)) ||
      constantTimeTokenEqual(headerTok, dashToken)
    ) {
      return { ok: true, email: null };
    }
    if (!cfTeam || !cfAud) {
      return { ok: false, status: 401, error: "unauthorized" };
    }
  }

  if (cfTeam && cfAud) {
    const jwt = getRequestHeader(req, "Cf-Access-Jwt-Assertion");
    if (!jwt) {
      return { ok: false, status: 401, error: "Missing Cloudflare Access JWT assertion." };
    }
    try {
      const { email } = await verifyCfJwt(jwt, cfTeam, cfAud);
      if (allowed.size > 0 && (!email || !allowed.has(email))) {
        return { ok: false, status: 403, error: `Access denied for ${email ?? "unknown"}.` };
      }
      return { ok: true, email };
    } catch (e) {
      return {
        ok: false,
        status: 401,
        error: `Invalid Cloudflare Access JWT: ${e instanceof Error ? e.message : String(e)}`,
      };
    }
  }

  if (allowed.size === 0) return { ok: true, email: null };
  const rawEmail = getRequestHeader(req, "cf-access-authenticated-user-email");
  const email = rawEmail?.toLowerCase() ?? null;
  if (!email) {
    return { ok: false, status: 403, error: "Missing Cloudflare Access identity header." };
  }
  if (!allowed.has(email)) {
    return { ok: false, status: 403, error: `Access denied for ${email}.` };
  }
  return { ok: true, email };
}

async function listPeers(scope = "repo"): Promise<Peer[]> {
  return brokerFetch<Peer[]>("/list-peers", {
    scope,
    cwd: DEFAULT_CWD,
    git_root: DEFAULT_GIT_ROOT,
    machine: DEFAULT_MACHINE,
  });
}

type TailnetNode = {
  id: string;
  hostName: string;
  dnsName: string;
  os: string;
  online: boolean;
  ips: string[];
  lastSeen: string;
  relay: string;
};

function slimNode(node: Record<string, unknown> | undefined): TailnetNode | null {
  if (!node) return null;
  const ips = Array.isArray(node.TailscaleIPs)
    ? node.TailscaleIPs.filter((ip): ip is string => typeof ip === "string")
    : [];
  return {
    id: String(node.ID ?? ""),
    hostName: String(node.HostName ?? ""),
    dnsName: String(node.DNSName ?? ""),
    os: String(node.OS ?? ""),
    online: Boolean(node.Online),
    ips,
    lastSeen: String(node.LastSeen ?? ""),
    relay: String(node.Relay ?? ""),
  };
}

async function runTailscaleStatus(): Promise<string> {
  let lastErr: Error | null = null;
  for (const bin of TAILSCALE_CANDIDATES) {
    try {
      const { stdout } = await execFileAsync(bin, ["status", "--json"], {
        timeout: 8000,
        maxBuffer: 4_000_000,
      });
      return stdout;
    } catch (e) {
      lastErr = e instanceof Error ? e : new Error(String(e));
    }
  }
  throw lastErr ?? new Error("tailscale not found");
}

async function readTailnet(): Promise<{ backendState: string; self: TailnetNode | null; peers: TailnetNode[] }> {
  const stdout = await runTailscaleStatus();
  const raw = JSON.parse(stdout) as {
    BackendState?: string;
    Self?: Record<string, unknown>;
    Peer?: Record<string, Record<string, unknown>>;
  };
  const peers: TailnetNode[] = [];
  if (raw.Peer && typeof raw.Peer === "object") {
    for (const node of Object.values(raw.Peer)) {
      const slim = slimNode(node);
      if (slim) peers.push(slim);
    }
  }
  return {
    backendState: raw.BackendState ?? "unknown",
    self: slimNode(raw.Self),
    peers,
  };
}

async function resolvePeerId(input: Record<string, unknown>): Promise<string | null> {
  if (typeof input.id === "string" && input.id.trim()) return input.id.trim();
  if (typeof input.nickname !== "string" || !input.nickname.trim()) return null;
  const nickname = input.nickname.trim();
  const matches = (await listPeers("fleet")).filter((peer) => peer.nickname === nickname);
  return matches.length === 1 ? (matches[0]?.id ?? null) : null;
}

async function serveStatic(url: URL, res: ServerResponse) {
  if (!isSafeDashboardPath(url.pathname)) {
    send(res, 403, "Forbidden");
    return;
  }
  const rel = url.pathname === "/" ? "index.html" : normalize(url.pathname.replace(/^\/+/, ""));
  const filePath = resolve(DASHBOARD_DIR, rel);
  try {
    const body = await readFile(filePath);
    const ext = extname(rel);
    const type =
      ext === ".css"
        ? "text/css; charset=utf-8"
        : ext === ".js"
          ? "text/javascript; charset=utf-8"
          : "text/html; charset=utf-8";
    res.writeHead(200, { "Content-Type": type });
    res.end(body);
  } catch {
    send(res, 404, "Not found");
  }
}

async function handleApi(
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
  accessEmail: string | null,
) {
  if (url.pathname === "/api/t3-receipts" && req.method === "GET") {
    res.setHeader("Cache-Control", "no-store");
    try {
      sendJson(res, 200, await readReport());
    } catch {
      sendJson(res, 503, { error: "T3 observer unavailable" });
    }
    return;
  }

  if (url.pathname === "/api/health") {
    sendJson(res, 200, {
      ok: true,
      broker_url: BROKER_URL,
      cwd: DEFAULT_CWD,
      git_root: DEFAULT_GIT_ROOT,
      machine: DEFAULT_MACHINE,
      access_email: accessEmail,
    });
    return;
  }

  if (url.pathname === "/api/events" && req.method === "GET") {
    await handleSseProxy(req, res);
    return;
  }

  if (url.pathname === "/api/capabilities") {
    try {
      const data = await brokerFetch<Record<string, unknown>>("/capabilities", {});
      sendJson(res, 200, { supported: true, ...data });
    } catch {
      sendJson(res, 200, {
        supported: false,
        message_contract: 0,
        sse_events: false,
        channels: false,
        blackboard: false,
      });
    }
    return;
  }

  if (url.pathname === "/api/thread") {
    const messageId = Number(url.searchParams.get("id") ?? "0");
    if (!Number.isInteger(messageId) || messageId <= 0) {
      sendJson(res, 400, { error: "valid positive message id required" });
      return;
    }
    try {
      const data = await brokerFetch<Record<string, unknown>>("/thread", { message_id: messageId });
      sendJson(res, 200, { supported: true, ...data });
    } catch (e) {
      if (e instanceof BrokerProxyError && e.status === 404) {
        sendJson(res, 200, { supported: false, found: false, messages: [] });
        return;
      }
      sendProxyError(res, e);
    }
    return;
  }

  if (url.pathname === "/api/channels" && req.method === "GET") {
    try {
      const data = await brokerFetch<Record<string, unknown>>("/channels", {});
      sendJson(res, 200, { supported: true, ...data });
    } catch (e) {
      if (e instanceof BrokerProxyError && e.status === 404) {
        sendJson(res, 200, { supported: false, ok: false, channels: [] });
        return;
      }
      sendProxyError(res, e);
    }
    return;
  }

  if (url.pathname === "/api/kv-list" && req.method === "GET") {
    const prefix = url.searchParams.get("prefix") ?? undefined;
    try {
      const data = await brokerFetch<Record<string, unknown>>("/kv-list", prefix ? { prefix } : {});
      sendJson(res, 200, { supported: true, ...data });
    } catch (e) {
      if (e instanceof BrokerProxyError && e.status === 404) {
        sendJson(res, 200, { supported: false, ok: false, entries: [] });
        return;
      }
      sendProxyError(res, e);
    }
    return;
  }

  if (url.pathname === "/api/broker-health") {
    try {
      sendJson(res, 200, await brokerFetch<Record<string, unknown>>("/health"));
    } catch (e) {
      sendJson(res, 502, { error: e instanceof Error ? e.message : String(e) });
    }
    return;
  }

  if (url.pathname === "/api/metrics") {
    try {
      sendJson(res, 200, { supported: true, ...(await brokerFetch<Record<string, unknown>>("/metrics")) });
    } catch {
      try {
        sendJson(res, 200, { supported: false, ...(await brokerFetch<Record<string, unknown>>("/health")) });
      } catch (e) {
        sendJson(res, 502, { error: e instanceof Error ? e.message : String(e) });
      }
    }
    return;
  }

  if (url.pathname === "/api/recent-messages") {
    const limit = Number(url.searchParams.get("limit") ?? "30") || 30;
    const peerId = url.searchParams.get("peer_id") ?? undefined;
    const unreadOnly = url.searchParams.get("unread_only") === "1";
    try {
      const data = await brokerFetch<Record<string, unknown>>("/recent-messages", {
        limit,
        ...(peerId ? { peer_id: peerId } : {}),
        unread_only: unreadOnly,
      });
      sendJson(res, 200, { supported: true, ...data });
    } catch (e) {
      if (e instanceof BrokerProxyError && e.status === 404) {
        sendJson(res, 200, { supported: false, ok: false, messages: [] });
        return;
      }
      sendJson(res, 502, { error: e instanceof Error ? e.message : String(e) });
    }
    return;
  }

  if (url.pathname === "/api/dead-letters" && req.method === "GET") {
    try {
      const data = await brokerFetch<Record<string, unknown>>("/dead-letters", { action: "list" });
      sendJson(res, 200, { supported: true, ...data });
    } catch (e) {
      if (e instanceof BrokerProxyError && (e.status === 404 || e.status === 403)) {
        sendJson(res, 200, { supported: false, ok: false, error: e.message, messages: [] });
        return;
      }
      sendJson(res, 502, { error: e instanceof Error ? e.message : String(e) });
    }
    return;
  }

  if (url.pathname === "/api/peers") {
    sendJson(res, 200, { peers: await listPeers(url.searchParams.get("scope") ?? "fleet") });
    return;
  }

  if (url.pathname === "/api/tailnet") {
    try {
      sendJson(res, 200, await readTailnet());
    } catch (e) {
      sendJson(res, 502, { error: e instanceof Error ? e.message : String(e) });
    }
    return;
  }

  if (url.pathname === "/api/purge" || url.pathname.includes("purge")) {
    sendJson(res, 404, { error: "not found" });
    return;
  }

  if (req.method !== "POST") {
    sendJson(res, 405, { error: "POST required" });
    return;
  }

  let body: Record<string, unknown>;
  try {
    body = await readBody(req);
  } catch (e) {
    if (e instanceof BodyError) {
      sendJson(res, e.status, { error: e.message });
      return;
    }
    sendJson(res, 400, { error: "invalid JSON" });
    return;
  }
  const id = await resolvePeerId(body);

  if (url.pathname === "/api/message") {
    if (!id || typeof body.message !== "string") {
      sendJson(res, 400, { error: "id or unique nickname plus message required" });
      return;
    }
    const payload: Record<string, unknown> = {
      from_id: DASHBOARD_PEER_ID,
      to_id: id,
      text: body.message,
    };
    if (typeof body.kind === "string" && body.kind.trim()) {
      payload.kind = body.kind.trim();
    }
    if (typeof body.reply_to_id === "number" && Number.isInteger(body.reply_to_id) && body.reply_to_id > 0) {
      payload.reply_to_id = body.reply_to_id;
    }
    try {
      sendJson(res, 200, await brokerFetch("/send-message", payload));
    } catch (e) {
      sendProxyError(res, e);
    }
    return;
  }

  if (url.pathname === "/api/channel-publish") {
    const channel = typeof body.channel === "string" ? body.channel.trim() : "";
    const text = typeof body.text === "string" ? body.text : typeof body.message === "string" ? body.message : "";
    if (!channel || !text.trim()) {
      sendJson(res, 400, { error: "channel and message required" });
      return;
    }
    try {
      sendJson(
        res,
        200,
        await brokerFetch("/channel-publish", {
          from_id: DASHBOARD_PEER_ID,
          channel,
          text,
          exclude_sender: false,
        }),
      );
    } catch (e) {
      sendProxyError(res, e);
    }
    return;
  }

  if (url.pathname === "/api/kv-set") {
    const key = typeof body.key === "string" ? body.key.trim() : "";
    const value = typeof body.value === "string" ? body.value : undefined;
    if (!key || value === undefined) {
      sendJson(res, 400, { error: "key and string value required" });
      return;
    }
    const ownerId =
      typeof body.owner_id === "string" && body.owner_id.trim() ? body.owner_id.trim() : DASHBOARD_PEER_ID;
    const payload: Record<string, unknown> = { key, value, owner_id: ownerId };
    if (body.ttl_ms !== undefined && body.ttl_ms !== null && body.ttl_ms !== "") {
      payload.ttl_ms = Number(body.ttl_ms);
    }
    if (body.if_absent !== undefined) {
      payload.if_absent = Boolean(body.if_absent);
    }
    if (body.expected_version !== undefined && body.expected_version !== null && body.expected_version !== "") {
      payload.expected_version = Number(body.expected_version);
    }
    try {
      sendJson(res, 200, await brokerFetch("/kv-set", payload));
    } catch (e) {
      sendProxyError(res, e);
    }
    return;
  }

  if (url.pathname === "/api/kv-delete") {
    const key = typeof body.key === "string" ? body.key.trim() : "";
    if (!key) {
      sendJson(res, 400, { error: "key required" });
      return;
    }
    const ownerId =
      typeof body.owner_id === "string" && body.owner_id.trim() ? body.owner_id.trim() : DASHBOARD_PEER_ID;
    const payload: Record<string, unknown> = { key, owner_id: ownerId };
    if (body.expected_version !== undefined && body.expected_version !== null && body.expected_version !== "") {
      payload.expected_version = Number(body.expected_version);
    }
    try {
      sendJson(res, 200, await brokerFetch("/kv-delete", payload));
    } catch (e) {
      sendProxyError(res, e);
    }
    return;
  }

  if (url.pathname === "/api/nickname") {
    if (!id || typeof body.value !== "string") {
      sendJson(res, 400, { error: "id plus value required" });
      return;
    }
    sendJson(res, 200, await brokerFetch("/set-nickname", { id, nickname: body.value }));
    return;
  }

  if (url.pathname === "/api/summary") {
    if (!id || typeof body.value !== "string") {
      sendJson(res, 400, { error: "id plus value required" });
      return;
    }
    sendJson(res, 200, await brokerFetch("/set-summary", { id, summary: body.value }));
    return;
  }

  if (url.pathname === "/api/context") {
    if (!id) {
      sendJson(res, 400, { error: "id or unique nickname required" });
      return;
    }
    sendJson(
      res,
      200,
      await brokerFetch("/set-context", {
        id,
        context_window: body.context_window ?? null,
        context_used: body.context_used ?? null,
        context_note: body.context_note ?? "",
      }),
    );
    return;
  }

  if (url.pathname === "/api/state") {
    if (!id) {
      sendJson(res, 400, { error: "id or unique nickname required" });
      return;
    }
    sendJson(
      res,
      200,
      await brokerFetch("/set-state", {
        id,
        ...(body.blocked_on !== undefined ? { blocked_on: body.blocked_on } : {}),
        ...(body.blocked_since !== undefined ? { blocked_since: body.blocked_since } : {}),
      }),
    );
    return;
  }

  if (url.pathname === "/api/dead-letters") {
    try {
      sendJson(res, 200, await brokerFetch("/dead-letters", body));
    } catch (e) {
      const status = e instanceof BrokerProxyError ? e.status : 502;
      sendJson(res, status, { error: e instanceof Error ? e.message : String(e) });
    }
    return;
  }

  if (url.pathname === "/api/broadcast") {
    if (typeof body.message !== "string" && typeof body.text !== "string") {
      sendJson(res, 400, { error: "message required" });
      return;
    }
    try {
      sendJson(
        res,
        200,
        await brokerFetch("/broadcast", {
          from_id: DASHBOARD_PEER_ID,
          scope: body.scope ?? "fleet",
          text: typeof body.text === "string" ? body.text : body.message,
          active_only: body.active_only !== false,
          ...(typeof body.runtime === "string" && body.runtime.trim() ? { runtime: body.runtime.trim() } : {}),
          cwd: DEFAULT_CWD,
          git_root: DEFAULT_GIT_ROOT,
          machine: DEFAULT_MACHINE,
        }),
      );
    } catch (e) {
      const status = e instanceof BrokerProxyError ? e.status : 502;
      sendJson(res, status, { error: e instanceof Error ? e.message : String(e) });
    }
    return;
  }

  sendJson(res, 404, { error: "not found" });
}

export function startDashboard() {
  if (!AUTH_TOKEN) {
    console.error("[claude-peers dashboard] WARNING: CLAUDE_PEERS_ADMIN_TOKEN / CLAUDE_PEERS_TOKEN is not set.");
  }
  if (
    DASHBOARD_HOST !== "127.0.0.1" &&
    DASHBOARD_HOST !== "::1" &&
    !DASHBOARD_TOKEN &&
    !(CF_ACCESS_TEAM_DOMAIN && CF_ACCESS_AUD)
  ) {
    console.error(
      `[claude-peers dashboard] WARNING: Bound to ${DASHBOARD_HOST} without CLAUDE_PEERS_DASHBOARD_TOKEN or verified Cloudflare Access JWT settings!`,
    );
  }
  if (DASHBOARD_ALLOWED_EMAILS.size > 0 && !(CF_ACCESS_TEAM_DOMAIN && CF_ACCESS_AUD)) {
    console.error(
      "[claude-peers dashboard] WARNING: CLAUDE_PEERS_DASHBOARD_ALLOWED_EMAILS is set without CLAUDE_PEERS_CF_ACCESS_TEAM_DOMAIN/AUD; trusting unverified header.",
    );
  }

  const server = createServer((req, res) => {
    void (async () => {
      if (!req.url) {
        send(res, 400, "Bad request");
        return;
      }
      const access = await verifyAccessRequest(req);
      if (!access.ok) {
        sendJson(res, access.status, { error: access.error });
        return;
      }
      const url = new URL(req.url, `http://${req.headers.host ?? `${DASHBOARD_HOST}:${DASHBOARD_PORT}`}`);
      if (url.pathname.startsWith("/api/")) {
        await handleApi(req, res, url, access.email);
        return;
      }
      await serveStatic(url, res);
    })().catch((e) => {
      if (!res.headersSent) {
        sendJson(res, 500, { error: e instanceof Error ? e.message : String(e) });
      } else if (!res.writableEnded) {
        res.end();
      }
    });
  });

  server.listen(DASHBOARD_PORT, DASHBOARD_HOST, () => {
    console.error(`[claude-peers dashboard] listening on http://${DASHBOARD_HOST}:${DASHBOARD_PORT} -> ${BROKER_URL}`);
  });
  return server;
}

if (import.meta.main) {
  startDashboard();
}

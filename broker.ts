#!/usr/bin/env bun
/**
 * claude-peers broker daemon (federated)
 *
 * HTTP + SQLite daemon coordinating peer discovery, leased message delivery,
 * long-poll wakeups, threads, broadcasts, and dead-letter recovery.
 *
 * Run directly: bun broker.ts
 */

import { readFileSync, statSync } from "node:fs";
import { hostname } from "node:os";
import { join } from "node:path";
import { createBrokerDb } from "./broker/db.ts";
import { readReport, inbox } from "./receipts/report.ts";
import { createBrokerHandlers, HttpError } from "./broker/handlers.ts";
import {
  BodyError,
  extractBearer,
  hashToken,
  matchesAnyTokenHash,
  readLimitedJson,
  userHome,
} from "./shared/core.ts";
import { messageContractVersion } from "./shared/peer-server.ts";
import type {
  AckMessagesRequest,
  BroadcastRequest,
  ChannelPublishRequest,
  ChannelSubscribeRequest,
  ClaimMessagesRequest,
  DeadLettersRequest,
  FleetEvent,
  FleetEventType,
  HeartbeatRequest,
  KvDeleteRequest,
  KvSetRequest,
  ListPeersRequest,
  MessageStatusRequest,
  PollMessagesRequest,
  RegisterRequest,
  SendMessageRequest,
  SetContextRequest,
  SetNicknameRequest,
  SetStateRequest,
  SetSummaryRequest,
  UnregisterRequest,
} from "./shared/types.ts";

// --- Broker Auth ---

function createBrokerAuth(opts: {
  envTokens: string[];
  adminEnvTokens: string[];
  tokensFile: string;
  tokenFileCheckMs: number;
  requireAuth: boolean;
  explicitOutboundToken?: string;
}) {
  let tokenFileMtime: number | null = null;
  let lastTokenFileCheck = 0;
  let acceptedTokenHashes: Buffer[] = [];
  let adminTokenHashes: Buffer[] = [];
  const authConfigured =
    opts.envTokens.length > 0 || opts.adminEnvTokens.length > 0 || Boolean(opts.tokensFile);

  function reloadTokens(): boolean {
    lastTokenFileCheck = Date.now();
    try {
      let fileTokens: string[] = [];
      let mtime: number | null = null;
      if (opts.tokensFile) {
        const stat = statSync(opts.tokensFile);
        fileTokens = readFileSync(opts.tokensFile, "utf8")
          .split(/\r?\n/)
          .map((token) => token.trim());
        mtime = stat.mtimeMs;
        if (process.platform !== "win32" && (stat.mode & 0o777) !== 0o600) {
          console.error("[claude-peers broker] WARNING: token file mode should be 600.");
        }
      }
      adminTokenHashes = [...new Set(opts.adminEnvTokens)].map(hashToken);
      const tokens = new Set([...opts.envTokens, ...opts.adminEnvTokens, ...fileTokens].filter(Boolean));
      acceptedTokenHashes = [...tokens].map(hashToken);
      tokenFileMtime = mtime;
      console.error(`[claude-peers broker] accepted tokens: ${acceptedTokenHashes.length}`);
      if (acceptedTokenHashes.length === 0) {
        console.error(
          `[claude-peers broker] WARNING: No accepted tokens. ${authConfigured || opts.requireAuth ? "Authenticated requests will be rejected." : "Broker is unauthenticated."}`,
        );
      }
      return true;
    } catch {
      console.error("[claude-peers broker] token file reload failed; keeping previous accepted tokens.");
      return false;
    }
  }

  function maybeReloadTokens(): void {
    const now = Date.now();
    if (!opts.tokensFile || now - lastTokenFileCheck < opts.tokenFileCheckMs) return;
    lastTokenFileCheck = now;
    try {
      if (statSync(opts.tokensFile).mtimeMs !== tokenFileMtime) reloadTokens();
    } catch {
      console.error("[claude-peers broker] token file reload failed; keeping previous accepted tokens.");
    }
  }

  function checkAuth(req: Request): { error: Response | null; isAdmin: boolean } {
    maybeReloadTokens();
    if (!authConfigured && !opts.requireAuth) return { error: null, isAdmin: false };
    const candidate = extractBearer(req.headers.get("Authorization")) ?? "";
    if (!matchesAnyTokenHash(candidate, acceptedTokenHashes)) {
      return { error: Response.json({ error: "unauthorized" }, { status: 401 }), isAdmin: false };
    }
    const isAdmin = adminTokenHashes.length > 0 && matchesAnyTokenHash(candidate, adminTokenHashes);
    return { error: null, isAdmin };
  }

  function outboundToken(): string {
    const explicit = opts.explicitOutboundToken?.trim();
    if (explicit) return explicit;
    if (!opts.tokensFile) return "";
    try {
      return (
        readFileSync(opts.tokensFile, "utf8")
          .split(/\r?\n/)
          .map((line) => line.trim())
          .find(Boolean) ?? ""
      );
    } catch {
      return "";
    }
  }

  function setupSignalReload(): void {
    if (process.platform !== "win32") {
      try {
        process.on("SIGHUP", () => {
          reloadTokens();
        });
      } catch {
        // Signal unsupported on this platform
      }
    }
  }

  return {
    reloadTokens,
    checkAuth,
    outboundToken,
    hasAdminTokens: () => adminTokenHashes.length > 0,
    tokenCount: () => acceptedTokenHashes.length,
    setupSignalReload,
  };
}

// --- In-Memory Long-Poll Waiters ---

class WaiterHub {
  private readonly messageWaiters = new Map<string, Set<() => void>>();
  private readonly replyWaiters = new Map<number, Set<() => void>>();

  private registerWaiter<K>(map: Map<K, Set<() => void>>, key: K, waitMs: number): Promise<void> {
    return new Promise((resolve) => {
      let waiters = map.get(key);
      if (!waiters) {
        waiters = new Set();
        map.set(key, waiters);
      }
      let settled = false;
      const done = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        const set = map.get(key);
        if (set) {
          set.delete(done);
          if (set.size === 0) map.delete(key);
        }
        resolve();
      };
      const timer = setTimeout(done, waitMs);
      waiters.add(done);
    });
  }

  private fireWaiters<K>(map: Map<K, Set<() => void>>, key: K): void {
    const waiters = map.get(key);
    if (!waiters) return;
    map.delete(key);
    for (const wake of waiters) {
      try {
        wake();
      } catch {
        // Ignore individual waiter wakeup errors
      }
    }
  }

  waitForMessage(peerId: string, waitMs: number): Promise<void> {
    return this.registerWaiter(this.messageWaiters, peerId, waitMs);
  }
  notifyMessage(peerId: string): void {
    this.fireWaiters(this.messageWaiters, peerId);
  }
  waitForReply(messageId: number, waitMs: number): Promise<void> {
    return this.registerWaiter(this.replyWaiters, messageId, waitMs);
  }
  notifyReply(messageId: number): void {
    this.fireWaiters(this.replyWaiters, messageId);
  }
  counts(): { message_waiters: number; reply_waiters: number } {
    let msgCount = 0;
    for (const set of this.messageWaiters.values()) msgCount += set.size;
    let replyCount = 0;
    for (const set of this.replyWaiters.values()) replyCount += set.size;
    return { message_waiters: msgCount, reply_waiters: replyCount };
  }
}

// --- Wake Tracker ---

function createWakeTracker(getOutboundToken: () => string) {
  const stats = { sent: 0, failed: 0, no_route: 0, unconfigured: 0 };

  function recordOutcome(outcome: string | undefined): void {
    if (outcome === "sent") stats.sent += 1;
    else if (outcome === "failed") stats.failed += 1;
    else if (outcome === "no-route") stats.no_route += 1;
    else if (outcome === "unconfigured") stats.unconfigured += 1;
  }

  async function forwardWake(
    url: string,
    body: { to_id: string; from_id: string; kind: string; message_id: number; cwd: string | null; machine: string | null },
  ): Promise<"sent" | "failed" | "no-route"> {
    try {
      const res = await fetch(url, {
        method: "POST",
        redirect: "error",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${getOutboundToken()}`,
        },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(3_000),
      });
      const json = (await res.json().catch(() => null)) as { ok?: boolean; error?: string } | null;
      if (json?.error === "no-route" || String(json?.error ?? "").startsWith("no wake route")) {
        stats.no_route += 1;
        return "no-route";
      }
      if (!res.ok || !json?.ok) {
        stats.failed += 1;
        return "failed";
      }
      stats.sent += 1;
      return "sent";
    } catch {
      stats.failed += 1;
      return "failed";
    }
  }

  return { recordOutcome, forwardWake, getWakeStats: () => ({ ...stats }) };
}

// --- Real-Time SSE Event Bus ---

class EventHub {
  private seq = 0;
  private readonly encoder = new TextEncoder();
  private readonly clients = new Set<ReadableStreamDefaultController<Uint8Array>>();
  private readonly recent: FleetEvent[] = [];

  emit(type: FleetEventType, data: Record<string, unknown>): FleetEvent {
    const evt: FleetEvent = { seq: ++this.seq, type, ts: new Date().toISOString(), data };
    this.recent.push(evt);
    if (this.recent.length > 100) this.recent.shift();
    if (this.clients.size > 0) {
      const chunk = this.encoder.encode(`id: ${evt.seq}\nevent: ${evt.type}\ndata: ${JSON.stringify(evt)}\n\n`);
      for (const ctrl of [...this.clients]) {
        try {
          ctrl.enqueue(chunk);
        } catch {
          this.clients.delete(ctrl);
        }
      }
    }
    return evt;
  }

  subscribe(req: Request, version: string): Response {
    let controllerRef: ReadableStreamDefaultController<Uint8Array> | null = null;
    let keepalive: ReturnType<typeof setInterval> | null = null;
    const cleanup = () => {
      if (keepalive) {
        clearInterval(keepalive);
        keepalive = null;
      }
      if (controllerRef) {
        this.clients.delete(controllerRef);
        controllerRef = null;
      }
    };
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        controllerRef = controller;
        this.clients.add(controller);
        const hello = JSON.stringify({ version, seq: this.seq, ts: new Date().toISOString(), recent: this.recent.slice(-20) });
        controller.enqueue(this.encoder.encode(`: connected\nevent: hello\ndata: ${hello}\n\n`));
        keepalive = setInterval(() => {
          try {
            controller.enqueue(this.encoder.encode(`: keepalive ${Date.now()}\n\n`));
          } catch {
            cleanup();
          }
        }, 20_000);
        req.signal.addEventListener("abort", () => {
          cleanup();
          try {
            controller.close();
          } catch {
            // already closed
          }
        });
      },
      cancel: () => cleanup(),
    });
    return new Response(stream, {
      status: 200,
      headers: {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache, no-transform",
        Connection: "keep-alive",
        "X-Accel-Buffering": "no",
      },
    });
  }

  subscriberCount(): number {
    return this.clients.size;
  }
}

// --- Daemon Configuration & Server ---

const BROKER_VERSION = "0.6.0";
const STARTED_AT = Date.now();
const LOCAL_HOSTNAME = hostname();

function parseNonNegativeInt(raw: string | undefined, fallback: number): number {
  if (raw === undefined || raw === "") return fallback;
  const parsed = Number(raw);
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : fallback;
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (raw === undefined || raw === "") return fallback;
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : fallback;
}

const HOST = process.env.CLAUDE_PEERS_HOST ?? "0.0.0.0";
const PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const DB_PATH = process.env.CLAUDE_PEERS_DB ?? join(userHome(), ".claude-peers.db");
const ENV_TOKENS = [
  process.env.CLAUDE_PEERS_TOKEN ?? "",
  ...(process.env.CLAUDE_PEERS_TOKENS ?? "").split(/[,\r\n]/).map((token) => token.trim()),
].filter(Boolean);
const ADMIN_ENV_TOKENS = [
  process.env.CLAUDE_PEERS_ADMIN_TOKEN ?? "",
  ...(process.env.CLAUDE_PEERS_ADMIN_TOKENS ?? "").split(/[,\r\n]/).map((token) => token.trim()),
].filter(Boolean);
const TOKENS_FILE = process.env.CLAUDE_PEERS_TOKENS_FILE ?? "";
const TOKEN_FILE_CHECK_MS = parsePositiveInt(process.env.CLAUDE_PEERS_TOKEN_FILE_CHECK_MS, 10_000);
const REQUIRE_AUTH =
  process.env.CLAUDE_PEERS_REQUIRE_AUTH === "1" || process.env.CLAUDE_PEERS_REQUIRE_AUTH === "true";
const TTL_MINUTES = parseInt(process.env.CLAUDE_PEERS_TTL_MINUTES ?? "20", 10);
const STALE_PEER_MS = Math.max(1, Number.isFinite(TTL_MINUTES) ? TTL_MINUTES : 20) * 60 * 1000;
const LEASE_TTL_MS = parsePositiveInt(process.env.CLAUDE_PEERS_LEASE_TTL_MS, 45_000);
const VISIBILITY_TIMEOUT_MS = parsePositiveInt(process.env.CLAUDE_PEERS_VISIBILITY_TIMEOUT_MS, 30_000);
const MAX_DELIVERY_ATTEMPTS = parseNonNegativeInt(process.env.CLAUDE_PEERS_MAX_DELIVERY_ATTEMPTS, 20);
const DELIVERED_RETENTION_DAYS = parseNonNegativeInt(process.env.CLAUDE_PEERS_DELIVERED_RETENTION_DAYS, 7);
const CLAIM_BATCH_SIZE = 100;

const auth = createBrokerAuth({
  envTokens: ENV_TOKENS,
  adminEnvTokens: ADMIN_ENV_TOKENS,
  tokensFile: TOKENS_FILE,
  tokenFileCheckMs: TOKEN_FILE_CHECK_MS,
  requireAuth: REQUIRE_AUTH,
  explicitOutboundToken: process.env.CLAUDE_PEERS_TOKEN,
});

if (!auth.reloadTokens()) process.exit(1);
if (REQUIRE_AUTH && auth.tokenCount() === 0) {
  console.error("[claude-peers broker] FATAL: CLAUDE_PEERS_REQUIRE_AUTH is set but no accepted tokens are configured.");
  process.exit(1);
}
auth.setupSignalReload();

const dbCtx = createBrokerDb({
  dbPath: DB_PATH,
  stalePeerMs: STALE_PEER_MS,
  deliveredRetentionDays: DELIVERED_RETENTION_DAYS,
  claimBatchSize: CLAIM_BATCH_SIZE,
  localHostname: LOCAL_HOSTNAME,
});

dbCtx.cleanStalePeers();
const cleanupTimer = setInterval(() => dbCtx.cleanStalePeers(), 30_000);

const waiters = new WaiterHub();
const events = new EventHub();
const wake = createWakeTracker(auth.outboundToken);
const handlers = createBrokerHandlers({
  dbCtx,
  waiters,
  wake,
  hasAdminTokens: auth.hasAdminTokens,
  emitEvent: (type, data) => events.emit(type, data),
  config: {
    leaseTtlMs: LEASE_TTL_MS,
    visibilityTimeoutMs: VISIBILITY_TIMEOUT_MS,
    maxDeliveryAttempts: MAX_DELIVERY_ATTEMPTS,
    claimBatchSize: CLAIM_BATCH_SIZE,
    leadWakeUrl: () => process.env.LEAD_WAKE_URL ?? "",
  },
});

const server = Bun.serve({
  port: PORT,
  hostname: HOST,
  idleTimeout: 60,
  async fetch(req) {
    const url = new URL(req.url);
    const path = url.pathname;

    if (req.method !== "POST") {
      if (path === "/health") {
        const stats = dbCtx.getHealthStats();
        return Response.json({
          status: "ok",
          peers: stats.peers,
          version: BROKER_VERSION,
          uptime_s: Math.floor((Date.now() - STARTED_AT) / 1000),
          unread_messages: stats.unread_messages,
          dead_letter_messages: stats.dead_letter_messages,
          active_leases: stats.active_leases,
          channels: stats.channels,
          kv_keys: stats.kv_keys,
          sse_subscribers: events.subscriberCount(),
          wake_stats: wake.getWakeStats(),
        });
      }
      if (path === "/metrics") {
        const authResult = auth.checkAuth(req);
        if (authResult.error) return authResult.error;
        const stats = dbCtx.getHealthStats();
        return Response.json({
          version: BROKER_VERSION,
          uptime_s: Math.floor((Date.now() - STARTED_AT) / 1000),
          ...stats,
          sse_subscribers: events.subscriberCount(),
          db_size_bytes: dbCtx.getDbSizeBytes(),
          counters: handlers.getCounters(),
          wake_stats: wake.getWakeStats(),
          waiters: waiters.counts(),
        });
      }
      if (path === "/events") {
        const authResult = auth.checkAuth(req);
        if (authResult.error) return authResult.error;
        return events.subscribe(req, BROKER_VERSION);
      }
      return new Response("claude-peers broker (federated)", { status: 200 });
    }

    const authResult = auth.checkAuth(req);
    if (authResult.error) return authResult.error;

    try {
      const parsed = await readLimitedJson(req);
      const body = (parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {}) as Record<string, unknown>;

      switch (path) {
        case "/capabilities":
          return Response.json({
            message_contract: messageContractVersion,
            claim_ack: true,
            idempotent_send: true,
            long_poll: true,
            sender_snapshot: true,
            message_status: true,
            nickname_routing: true,
            set_state: true,
            admin_token: auth.hasAdminTokens(),
            threads: true,
            wait_for_reply: true,
            broadcast: true,
            dead_letters: true,
            recent_messages: true,
            metrics: true,
            sse_events: true,
            channels: true,
            blackboard: true,
          });
        case "/t3-inbox": {
          if (typeof body.from !== "string" || typeof body.source !== "string")
            return Response.json({ error:"missing T3 address" }, {status:400});
          try {
            return Response.json({ receipts:inbox(await readReport(),body.from,body.source) });
          } catch {
            return Response.json({ error:"T3 observer unavailable" }, {status:503});
          }
        }
        case "/register":
          return Response.json(handlers.handleRegister(body as unknown as RegisterRequest));
        case "/heartbeat":
          return Response.json(handlers.handleHeartbeat(body as unknown as HeartbeatRequest));
        case "/set-summary":
          handlers.handleSetSummary(body as unknown as SetSummaryRequest, authResult.isAdmin);
          return Response.json({ ok: true });
        case "/set-nickname":
          return Response.json(handlers.handleSetNickname(body as unknown as SetNicknameRequest, authResult.isAdmin));
        case "/set-context":
          handlers.handleSetContext(body as unknown as SetContextRequest, authResult.isAdmin);
          return Response.json({ ok: true });
        case "/set-state":
          return Response.json(handlers.handleSetState(body as unknown as SetStateRequest, authResult.isAdmin));
        case "/list-peers":
          return Response.json(handlers.handleListPeers(body as unknown as ListPeersRequest));
        case "/send-message":
          return Response.json(await handlers.handleSendMessage(body as unknown as SendMessageRequest));
        case "/poll-messages":
          return Response.json(handlers.handlePollMessages(body as unknown as PollMessagesRequest));
        case "/claim-messages":
          return Response.json(await handlers.handleClaimMessages(body as unknown as ClaimMessagesRequest));
        case "/ack-messages":
          return Response.json(handlers.handleAckMessages(body as unknown as AckMessagesRequest));
        case "/message-status":
          return Response.json(handlers.handleMessageStatus(body as unknown as MessageStatusRequest));
        case "/thread":
          return Response.json(handlers.handleThread(body));
        case "/wait-for-reply":
          return Response.json(await handlers.handleWaitForReply(body));
        case "/broadcast":
          return Response.json(handlers.handleBroadcast(body as unknown as BroadcastRequest));
        case "/dead-letters":
          return Response.json(handlers.handleDeadLetters(body as unknown as DeadLettersRequest, authResult.isAdmin));
        case "/recent-messages":
          return Response.json(handlers.handleRecentMessages(body));
        case "/channel-subscribe":
          return Response.json(handlers.handleChannelSubscribe(body as unknown as ChannelSubscribeRequest, authResult.isAdmin));
        case "/channel-unsubscribe":
          return Response.json(handlers.handleChannelUnsubscribe(body as unknown as ChannelSubscribeRequest, authResult.isAdmin));
        case "/channel-publish":
          return Response.json(handlers.handleChannelPublish(body as unknown as ChannelPublishRequest));
        case "/channels":
          return Response.json(handlers.handleListChannels(body));
        case "/kv-set":
          return Response.json(handlers.handleKvSet(body as unknown as KvSetRequest, authResult.isAdmin));
        case "/kv-get":
          return Response.json(handlers.handleKvGet(body));
        case "/kv-list":
          return Response.json(handlers.handleKvList(body));
        case "/kv-delete":
          return Response.json(handlers.handleKvDelete(body as unknown as KvDeleteRequest, authResult.isAdmin));
        case "/unregister":
          handlers.handleUnregister(body as unknown as UnregisterRequest, authResult.isAdmin);
          return Response.json({ ok: true });
        default:
          return Response.json({ error: "not found" }, { status: 404 });
      }
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      const status = e instanceof HttpError || e instanceof BodyError ? e.status : 500;
      const details = e instanceof HttpError && e.details ? e.details : {};
      return Response.json({ error: msg, ...details }, { status });
    }
  },
});

const shutdown = () => {
  clearInterval(cleanupTimer);
  server.stop(true);
  dbCtx.close();
  process.exit(0);
};
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

console.error(`[claude-peers broker] listening on ${HOST}:${PORT} (db: ${DB_PATH})`);

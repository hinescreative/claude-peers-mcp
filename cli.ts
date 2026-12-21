#!/usr/bin/env bun
/**
 * claude-peers CLI (federated)
 *
 * Utility commands for inspecting and controlling the fleet broker.
 */

import { existsSync } from "node:fs";
import { defaultPinsPath, loadClaudePeersEnv, userHome } from "./shared/core.ts";
import { formatBroadcastResponse, formatThreadResponse } from "./shared/peer-server.ts";
import type {
  BroadcastResponse,
  ChannelPublishResponse,
  ChannelsResponse,
  DeadLettersResponse,
  KvDeleteResponse,
  KvGetResponse,
  KvListResponse,
  KvSetResponse,
  MessageStatusResponse,
  Peer,
  ThreadResponse,
} from "./shared/types.ts";

const inherited = await loadClaudePeersEnv();
const BROKER_PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const BROKER_URL =
  process.env.CLAUDE_PEERS_BROKER_URL ??
  inherited.CLAUDE_PEERS_BROKER_URL ??
  `http://127.0.0.1:${BROKER_PORT}`;
const AUTH_TOKEN =
  process.env.CLAUDE_PEERS_ADMIN_TOKEN ??
  process.env.CLAUDE_PEERS_TOKEN ??
  inherited.CLAUDE_PEERS_ADMIN_TOKEN ??
  inherited.CLAUDE_PEERS_TOKEN ??
  "";

function authHeaders(): Record<string, string> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (AUTH_TOKEN) {
    headers["Authorization"] = `Bearer ${AUTH_TOKEN}`;
  }
  return headers;
}

async function brokerFetch<T>(path: string, body?: unknown): Promise<T> {
  const opts: RequestInit = body
    ? {
        method: "POST",
        headers: authHeaders(),
        body: JSON.stringify(body),
      }
    : {
        headers: AUTH_TOKEN ? { Authorization: `Bearer ${AUTH_TOKEN}` } : undefined,
      };
  const res = await fetch(`${BROKER_URL}${path}`, {
    ...opts,
    signal: AbortSignal.timeout(path === "/send-message" || path === "/broadcast" ? 10_000 : 3000),
  });
  if (!res.ok) {
    throw new Error(`${res.status}: ${await res.text()}`);
  }
  const text = await res.text();
  try {
    return JSON.parse(text) as T;
  } catch {
    throw new Error(`Non-JSON response from ${path}`);
  }
}

const rawArgs = process.argv.slice(2);
const jsonMode = rawArgs.includes("--json");
const args = rawArgs.filter((arg) => arg !== "--json");
const cmd = args[0];

function printPeerLines(peers: Peer[]) {
  for (const p of peers) {
    const nick = p.nickname ? ` (${p.nickname})` : "";
    const rt = p.runtime ? ` runtime=${p.runtime}` : "";
    const blk = p.blocked_on ? ` blocked_on=${p.blocked_on}` : "";
    console.log(`  ${p.id}${nick}  [${p.machine}]  PID:${p.pid}${rt}${blk}  ${p.cwd}`);
    if (p.summary) console.log(`         ${p.summary}`);
    if (p.tty) console.log(`         TTY: ${p.tty}`);
    console.log(`         Last seen: ${p.last_seen}`);
  }
}

switch (cmd) {
  case "status": {
    try {
      const health = await brokerFetch<{
        status: string;
        peers: number;
        version?: string;
        uptime_s?: number;
        unread_messages?: number;
        dead_letter_messages?: number;
        active_leases?: number;
      }>("/health");
      const peers =
        health.peers > 0
          ? await brokerFetch<Peer[]>("/list-peers", { scope: "fleet", cwd: "/", git_root: null })
          : [];
      if (jsonMode) {
        console.log(JSON.stringify({ url: BROKER_URL, health, peers }, null, 2));
        break;
      }
      const metaParts = [
        health.version ? `v${health.version}` : null,
        health.uptime_s !== undefined ? `uptime ${health.uptime_s}s` : null,
        health.unread_messages !== undefined ? `unread ${health.unread_messages}` : null,
        health.dead_letter_messages ? `dead-letter ${health.dead_letter_messages}` : null,
        health.active_leases !== undefined ? `leases ${health.active_leases}` : null,
      ].filter(Boolean);
      console.log(
        `Broker: ${health.status} (${health.peers} peer(s) registered${metaParts.length ? `; ${metaParts.join(", ")}` : ""})`,
      );
      console.log(`URL: ${BROKER_URL}`);
      if (peers.length > 0) {
        console.log("\nPeers:");
        printPeerLines(peers);
      }
    } catch {
      console.log(`Broker at ${BROKER_URL} is not reachable.`);
      process.exitCode = 1;
    }
    break;
  }

  case "peers": {
    try {
      const peers = await brokerFetch<Peer[]>("/list-peers", {
        scope: "fleet",
        cwd: "/",
        git_root: null,
      });
      if (jsonMode) {
        console.log(JSON.stringify(peers, null, 2));
        break;
      }
      if (peers.length === 0) {
        console.log("No peers registered.");
      } else {
        for (const p of peers) {
          const nick = p.nickname ? ` (${p.nickname})` : "";
          const rt = p.runtime ? ` runtime=${p.runtime}` : "";
          const blk = p.blocked_on ? ` blocked_on=${p.blocked_on}` : "";
          const parts = [`${p.id}${nick}  [${p.machine}]  PID:${p.pid}${rt}${blk}  ${p.cwd}`];
          if (p.summary) parts.push(`  Summary: ${p.summary}`);
          console.log(parts.join("\n"));
        }
      }
    } catch {
      console.log(`Broker at ${BROKER_URL} is not reachable.`);
      process.exitCode = 1;
    }
    break;
  }

  case "send": {
    const toId = args[1];
    const msg = args.slice(2).join(" ");
    if (!toId || !msg) {
      console.error("Usage: bun cli.ts send <peer-id|@nickname> <message>");
      process.exit(1);
    }
    try {
      const result = await brokerFetch<{
        ok: boolean;
        error?: string;
        message_id?: number;
        resolved_to_id?: string;
        wake?: string;
      }>("/send-message", {
        from_id: "cli",
        to_id: toId,
        text: msg,
      });
      if (jsonMode) {
        console.log(JSON.stringify(result, null, 2));
      } else if (result.ok) {
        const target =
          result.resolved_to_id && result.resolved_to_id !== toId
            ? `${toId} (${result.resolved_to_id})`
            : toId;
        const wake = result.wake ? `\nwake: ${result.wake}` : "";
        console.log(`Message sent to ${target} (id=${result.message_id ?? "?"}).${wake}`);
      } else {
        console.error(`Failed: ${result.error}`);
      }
      if (!result.ok || result.wake === "no-route" || result.wake === "failed") process.exitCode = 1;
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "broadcast": {
    const scope = args[1];
    const msg = args.slice(2).join(" ");
    if (!scope || !["fleet", "machine", "directory", "repo"].includes(scope) || !msg) {
      console.error("Usage: bun cli.ts broadcast <fleet|machine|directory|repo> <message>");
      process.exit(1);
    }
    try {
      const result = await brokerFetch<BroadcastResponse>("/broadcast", {
        from_id: "cli",
        scope,
        text: msg,
        cwd: process.cwd(),
      });
      console.log(jsonMode ? JSON.stringify(result, null, 2) : formatBroadcastResponse(result));
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "set-state": {
    const peerId = args[1];
    const value = args.slice(2).join(" ");
    if (!peerId || !value) {
      console.error("Usage: bun cli.ts set-state <peer-id> <blocked_on|clear>");
      process.exit(1);
    }
    try {
      const blockedOn = value === "clear" || value === "null" ? null : value;
      const res = await brokerFetch<{ ok: boolean; found: boolean }>("/set-state", {
        id: peerId,
        blocked_on: blockedOn,
      });
      console.log(JSON.stringify(res, null, 2));
      if (!res.found) process.exitCode = 1;
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "msg-status": {
    const id = Number(args[1]);
    if (!Number.isSafeInteger(id) || id <= 0) {
      console.error("Usage: bun cli.ts msg-status <message-id>");
      process.exit(1);
    }
    try {
      const res = await brokerFetch<MessageStatusResponse>("/message-status", { id });
      console.log(JSON.stringify(res, null, 2));
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "thread": {
    const id = Number(args[1]);
    if (!Number.isSafeInteger(id) || id <= 0) {
      console.error("Usage: bun cli.ts thread <message-id>");
      process.exit(1);
    }
    try {
      const res = await brokerFetch<ThreadResponse>("/thread", { message_id: id });
      console.log(jsonMode ? JSON.stringify(res, null, 2) : formatThreadResponse(res));
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "dead-letters": {
    const sub = args[1] ?? "list";
    try {
      if (sub === "list") {
        const res = await brokerFetch<DeadLettersResponse>("/dead-letters", { action: "list" });
        if (jsonMode) {
          console.log(JSON.stringify(res, null, 2));
        } else if (!res.messages?.length) {
          console.log("No dead-lettered messages.");
        } else {
          for (const m of res.messages) {
            console.log(`#${m.id} ${m.from_id} -> ${m.to_id} attempts=${m.delivery_attempts ?? 0} (${m.sent_at})`);
            console.log(`  ${m.text}`);
          }
        }
      } else if (sub === "replay" || sub === "discard") {
        const ids = args.slice(2).map(Number).filter((n) => Number.isSafeInteger(n) && n > 0);
        if (!ids.length) {
          console.error(`Usage: bun cli.ts dead-letters ${sub} <id> [id...]`);
          process.exit(1);
        }
        const res = await brokerFetch<DeadLettersResponse>("/dead-letters", { action: sub, message_ids: ids });
        console.log(JSON.stringify(res, null, 2));
      } else {
        console.error("Usage: bun cli.ts dead-letters [list|replay <id...>|discard <id...>]");
        process.exit(1);
      }
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "metrics": {
    try {
      let data: Record<string, unknown>;
      try {
        data = await brokerFetch<Record<string, unknown>>("/metrics");
      } catch {
        data = await brokerFetch<Record<string, unknown>>("/health");
      }
      console.log(JSON.stringify(data, null, 2));
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "doctor": {
    const pinsPath = defaultPinsPath();
    const report: Record<string, unknown> = {
      platform: process.platform,
      arch: process.arch,
      bun: Bun.version,
      home: userHome(),
      pins_file: pinsPath,
      pins_present: existsSync(pinsPath),
      broker_url: BROKER_URL,
      token_configured: Boolean(AUTH_TOKEN),
    };
    try {
      report.health = await brokerFetch<Record<string, unknown>>("/health");
    } catch (e) {
      report.health_error = e instanceof Error ? e.message : String(e);
      process.exitCode = 1;
    }
    if (!report.health_error) {
      try {
        report.capabilities = await brokerFetch<Record<string, unknown>>("/capabilities", {});
      } catch (e) {
        report.capabilities_error = e instanceof Error ? e.message : String(e);
        process.exitCode = 1;
      }
    }
    if (jsonMode) {
      console.log(JSON.stringify(report, null, 2));
      break;
    }
    console.log(`Platform: ${report.platform} (${report.arch}), Bun ${report.bun}`);
    console.log(`Home: ${report.home}`);
    console.log(`Pins file: ${report.pins_file} (${report.pins_present ? "present" : "absent"})`);
    console.log(`Broker URL: ${report.broker_url}`);
    console.log(`Token configured: ${report.token_configured ? "yes" : "no"}`);
    if (report.health) console.log(`Health: OK ${JSON.stringify(report.health)}`);
    else console.log(`Health: UNREACHABLE (${report.health_error})`);
    if (report.capabilities) console.log(`Auth & Capabilities: OK ${JSON.stringify(report.capabilities)}`);
    else if (report.capabilities_error) console.log(`Auth & Capabilities: FAILED (${report.capabilities_error})`);
    break;
  }

  case "watch": {
    const sec = Math.max(1, Number(args[1] ?? "5") || 5);
    let stopped = false;
    const stopWatch = () => {
      stopped = true;
      process.exit(0);
    };
    process.on("SIGINT", stopWatch);
    process.on("SIGTERM", stopWatch);
    while (!stopped) {
      try {
        const [health, peers] = await Promise.all([
          brokerFetch<{ status: string; peers: number; version?: string }>("/health"),
          brokerFetch<Peer[]>("/list-peers", { scope: "fleet", cwd: "/", git_root: null }),
        ]);
        console.clear();
        console.log(`[${new Date().toLocaleTimeString()}] ${BROKER_URL} (${health.status}, ${health.peers} peers${health.version ? `, v${health.version}` : ""})\n`);
        printPeerLines(peers);
      } catch (e) {
        console.clear();
        console.log(`[${new Date().toLocaleTimeString()}] Broker unreachable: ${e instanceof Error ? e.message : String(e)}`);
      }
      await Bun.sleep(sec * 1000);
    }
    break;
  }

  case "stream": {
    try {
      const res = await fetch(`${BROKER_URL}/events`, {
        headers: AUTH_TOKEN ? { Authorization: `Bearer ${AUTH_TOKEN}` } : undefined,
      });
      const ct = res.headers.get("content-type") ?? "";
      if (!res.ok || !ct.includes("text/event-stream") || !res.body) {
        console.error(`Broker at ${BROKER_URL} does not support SSE /events (upgrade broker to v0.5.0+).`);
        process.exit(1);
      }
      if (!jsonMode) {
        console.log(`Streaming live fleet events from ${BROKER_URL}/events (Ctrl+C to stop)...`);
      }
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buf = "";
      let currentEvent = "message";
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        const lines = buf.split(/\r?\n/);
        buf = lines.pop() ?? "";
        for (const line of lines) {
          if (line.startsWith("event:")) {
            currentEvent = line.slice(6).trim();
          } else if (line.startsWith("data:")) {
            const payload = line.slice(5).trim();
            if (jsonMode) {
              console.log(payload);
            } else {
              try {
                const parsed = JSON.parse(payload) as { seq?: number; type?: string; ts?: string; data?: unknown };
                if (currentEvent === "hello") {
                  console.log(`[connected] broker v${(parsed as any).version ?? "?"} (seq=${parsed.seq ?? 0})`);
                } else {
                  const ts = parsed.ts ? new Date(parsed.ts).toLocaleTimeString() : new Date().toLocaleTimeString();
                  console.log(`[${ts}] #${parsed.seq ?? "?"} ${parsed.type ?? currentEvent} ${JSON.stringify(parsed.data ?? parsed)}`);
                }
              } catch {
                console.log(`[${currentEvent}] ${payload}`);
              }
            }
          }
        }
      }
    } catch (e) {
      console.error(`Stream error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "channels": {
    try {
      const res = await brokerFetch<ChannelsResponse>("/channels", {});
      if (jsonMode) {
        console.log(JSON.stringify(res, null, 2));
        break;
      }
      if (!res.channels.length) {
        console.log("No active channels.");
      } else {
        for (const c of res.channels) {
          console.log(
            `#${c.channel}  (${c.subscriber_count} sub(s), ${c.message_count} msg(s))  [${c.subscribers.join(", ") || "none"}]`,
          );
        }
      }
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "publish": {
    const channel = args[1];
    const message = args.slice(2).join(" ");
    if (!channel || !message) {
      console.error("Usage: bun cli.ts publish <channel> <message>");
      process.exit(1);
    }
    try {
      const res = await brokerFetch<ChannelPublishResponse>("/channel-publish", {
        from_id: "cli",
        channel,
        text: message,
        exclude_sender: false,
      });
      if (jsonMode) {
        console.log(JSON.stringify(res, null, 2));
      } else {
        console.log(`Published to #${res.channel} (${res.sent_count} subscriber(s)).`);
      }
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "kv": {
    const sub = args[1] ?? "list";
    try {
      if (sub === "list") {
        const prefix = args[2];
        const res = await brokerFetch<KvListResponse>("/kv-list", prefix ? { prefix } : {});
        if (jsonMode) {
          console.log(JSON.stringify(res, null, 2));
        } else if (!res.entries.length) {
          console.log("Blackboard is empty.");
        } else {
          for (const e of res.entries) {
            const ttl = e.expires_at ? ` expires=${e.expires_at}` : "";
            const owner = e.owner_id ? ` owner=${e.owner_id}` : "";
            console.log(`${e.key} (v${e.version}${owner}${ttl}) = ${e.value}`);
          }
        }
      } else if (sub === "get") {
        const key = args[2];
        if (!key) {
          console.error("Usage: bun cli.ts kv get <key>");
          process.exit(1);
        }
        const res = await brokerFetch<KvGetResponse>("/kv-get", { key });
        console.log(JSON.stringify(res, null, 2));
        if (!res.found) process.exitCode = 1;
      } else if (sub === "set") {
        const key = args[2];
        const rest = args.slice(3);
        let ttlSec: number | undefined;
        let ifAbsent = false;
        const valueParts: string[] = [];
        for (let i = 0; i < rest.length; i++) {
          if (rest[i] === "--ttl" && rest[i + 1]) {
            ttlSec = Number(rest[++i]);
          } else if (rest[i] === "--if-absent") {
            ifAbsent = true;
          } else {
            valueParts.push(rest[i]!);
          }
        }
        const value = valueParts.join(" ");
        if (!key || !value) {
          console.error("Usage: bun cli.ts kv set <key> <value> [--ttl <sec>] [--if-absent]");
          process.exit(1);
        }
        const res = await brokerFetch<KvSetResponse>("/kv-set", {
          key,
          value,
          owner_id: "cli",
          ...(ttlSec && Number.isFinite(ttlSec) && ttlSec > 0 ? { ttl_ms: Math.floor(ttlSec * 1000) } : {}),
          ...(ifAbsent ? { if_absent: true } : {}),
        });
        console.log(JSON.stringify(res, null, 2));
      } else if (sub === "del" || sub === "delete") {
        const key = args[2];
        if (!key) {
          console.error("Usage: bun cli.ts kv del <key>");
          process.exit(1);
        }
        const res = await brokerFetch<KvDeleteResponse>("/kv-delete", { key, owner_id: "cli" });
        console.log(JSON.stringify(res, null, 2));
      } else {
        console.error("Usage: bun cli.ts kv <list [prefix]|get <key>|set <key> <value> [--ttl <sec>] [--if-absent]|del <key>>");
        process.exit(1);
      }
    } catch (e) {
      console.error(`Error: ${e instanceof Error ? e.message : String(e)}`);
      process.exitCode = 1;
    }
    break;
  }

  case "kill-broker": {
    const isLocal = BROKER_URL.includes("127.0.0.1") || BROKER_URL.includes("localhost");
    if (!isLocal) {
      console.error(`Cannot kill a remote broker (${BROKER_URL}). SSH into the broker host to stop it.`);
      process.exit(1);
    }
    try {
      const health = await brokerFetch<{ status: string; peers: number }>("/health");
      console.log(`Broker has ${health.peers} peer(s). Shutting down...`);
      let pids: string[] = [];
      if (process.platform === "win32") {
        const proc = Bun.spawnSync([
          "powershell",
          "-NoProfile",
          "-Command",
          `Get-NetTCPConnection -LocalPort ${BROKER_PORT} -State Listen -ErrorAction SilentlyContinue | Select-Object -ExpandProperty OwningProcess -Unique`,
        ]);
        pids = new TextDecoder()
          .decode(proc.stdout)
          .trim()
          .split(/\r?\n/)
          .map((p) => p.trim())
          .filter(Boolean);
      } else {
        const proc = Bun.spawnSync(["lsof", "-ti", `:${BROKER_PORT}`]);
        pids = new TextDecoder()
          .decode(proc.stdout)
          .trim()
          .split("\n")
          .filter(Boolean);
      }
      for (const pid of pids) {
        const parsed = parseInt(pid, 10);
        if (Number.isInteger(parsed) && parsed > 0) {
          process.kill(parsed, "SIGTERM");
        }
      }
      console.log(pids.length ? "Broker stopped." : "No local listener found on broker port.");
    } catch {
      console.log("Broker is not running.");
    }
    break;
  }

  default:
    console.log(`claude-peers CLI (federated)

Usage:
  bun cli.ts status [--json]                     Show broker status, metrics, and all peers
  bun cli.ts peers [--json]                      List all peers (across fleet)
  bun cli.ts send <id|@nick> <msg> [--json]      Send a message to a peer ID or @nickname
  bun cli.ts broadcast <scope> <msg> [--json]    Broadcast to fleet|machine|directory|repo
  bun cli.ts channels [--json]                   List active topic channels and subscribers
  bun cli.ts publish <channel> <msg> [--json]    Publish a message to a topic channel
  bun cli.ts kv <list|get|set|del> [...]         Read/write shared fleet blackboard & TTL locks
  bun cli.ts stream [--json]                     Stream real-time SSE fleet events
  bun cli.ts set-state <id> <state|clear>        Set or clear peer blocked_on state
  bun cli.ts msg-status <id>                     Inspect message delivery status and replies
  bun cli.ts thread <id> [--json]                Show full conversation thread for a message
  bun cli.ts dead-letters [list|replay|discard]  Inspect or manage dead-lettered messages
  bun cli.ts metrics                             Show detailed broker metrics
  bun cli.ts watch [seconds]                     Live-refresh fleet peers every N seconds
  bun cli.ts doctor [--json]                     Diagnose broker connectivity, auth, and local setup
  bun cli.ts kill-broker                         Stop the broker daemon (local only)

Environment:
  CLAUDE_PEERS_BROKER_URL    Broker URL (default: http://127.0.0.1:7899)
  CLAUDE_PEERS_TOKEN         Auth token for broker
  CLAUDE_PEERS_ADMIN_TOKEN   Optional admin token (overrides peer token / manages DLQ)`);
}

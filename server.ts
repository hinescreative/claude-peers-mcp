#!/usr/bin/env bun
/**
 * claude-peers MCP server (federated)
 *
 * Spawned by Claude Code as a stdio MCP server (one per instance).
 * Connects to the shared broker daemon for peer discovery and messaging.
 * Declares claude/channel capability to push inbound messages immediately.
 *
 * Supports both local and remote brokers via CLAUDE_PEERS_BROKER_URL.
 */

import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { isPublisher } from "./shared/t3.ts";
import { resolveServerPin } from "./shared/pins.ts";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { appendFileSync, mkdirSync } from "node:fs";
import { createConnection } from "node:net";
import { hostname } from "node:os";
import { join } from "node:path";
import {
  cwdBasename,
  defaultNickname,
  generateSummary,
  getGitBranch,
  getGitRoot,
  getRecentFiles,
  getTty,
  loadClaudePeersEnv,
  parseIntervalMs,
  parseOptionalInt,
  sleep,
  stablePeerId,
  userHome,
} from "./shared/core.ts";
import { buildPeerTools, createPeerRuntime, handlePeerTool } from "./shared/peer-server.ts";
import type { Message, Peer, PollMessagesResponse } from "./shared/types.ts";

// --- Configuration ---

const INHERITED_ENV =
  process.env.CLAUDE_PEERS_BROKER_URL === undefined && process.env.CLAUDE_PEERS_PORT === undefined
    ? await loadClaudePeersEnv()
    : {};
const BROKER_PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const BROKER_URL =
  process.env.CLAUDE_PEERS_BROKER_URL ?? INHERITED_ENV.CLAUDE_PEERS_BROKER_URL ?? `http://127.0.0.1:${BROKER_PORT}`;
const AUTH_TOKEN = process.env.CLAUDE_PEERS_TOKEN ?? INHERITED_ENV.CLAUDE_PEERS_TOKEN ?? "";
const MACHINE_NAME = process.env.CLAUDE_PEERS_MACHINE ?? INHERITED_ENV.CLAUDE_PEERS_MACHINE ?? hostname();
const DEFAULT_NICKNAME = process.env.CLAUDE_PEERS_NICKNAME ?? process.env.CLAUDE_PEER_NAME ?? "";
const CHANNEL_DISABLED =
  process.env.CLAUDE_PEERS_DISABLE_CHANNEL === "1" || process.env.CLAUDE_PEERS_DISABLE_CHANNEL === "true";
const DOORBELL_DIR = process.env.CLAUDE_PEERS_DOORBELL_DIR ?? join(userHome(), ".claude-peers", "doorbell");
const HOST_INBOX_SOCKET = process.env.CLAUDE_CODE_MESSAGING_SOCKET ?? "";
const HOST_INBOX_TOKEN = process.env.CLAUDE_CODE_MESSAGING_TOKEN ?? "";
const HOST_INBOX_DISABLED =
  process.env.CLAUDE_PEERS_DISABLE_INBOX === "1" || process.env.CLAUDE_PEERS_DISABLE_INBOX === "true";
const HOST_INBOX_WRITE_TIMEOUT_MS = 5000;
const CHANNEL_RESPONSE_DELAY_MS = Math.max(0, parseInt(process.env.CLAUDE_PEERS_RESPONSE_DELAY_MS ?? "0", 10) || 0);
const POLL_INTERVAL_MS = parseIntervalMs(process.env.CLAUDE_PEERS_POLL_INTERVAL_MS, 1000);
const LONG_POLL_EXPLICIT = process.env.CLAUDE_PEERS_LONG_POLL_MS !== undefined;
const LONG_POLL_MS = (() => {
  const raw = process.env.CLAUDE_PEERS_LONG_POLL_MS;
  if (raw === undefined || raw === "") return 20_000;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed <= 0) return 0;
  return Math.min(25_000, Math.floor(parsed));
})();

const LOCAL_MESSAGE_BUFFER_MAX_COUNT = 100;
const LOCAL_MESSAGE_BUFFER_MAX_BYTES = 1024 * 1024;
const PUSH_REMINDER_MS = 5 * 60_000;
const MAX_ACKNOWLEDGED_IDS = 4096;

const rt = createPeerRuntime({
  logPrefix: "claude-peers",
  brokerUrl: BROKER_URL,
  authToken: AUTH_TOKEN,
  machineName: MACHINE_NAME,
  nickname: DEFAULT_NICKNAME,
  contextWindow: parseOptionalInt(process.env.CLAUDE_PEERS_CONTEXT_WINDOW),
  contextUsed: parseOptionalInt(process.env.CLAUDE_PEERS_CONTEXT_USED),
  contextNote: process.env.CLAUDE_PEERS_CONTEXT_NOTE ?? "",
  runtime: () => (CHANNEL_DISABLED ? "poll" : "claude"),
  unregisterOnExit: true,
  probeCapabilities: true,
});

// --- Claude Push & Local Delivery Buffer ---

type BufferedMessage = {
  id: number;
  from_id: string;
  from_summary: string;
  from_cwd: string;
  from_machine: string;
  text: string;
  sent_at: string;
  kind?: Message["kind"];
  reply_to_id?: number | null;
};

type SenderDetails = Pick<Peer, "summary" | "cwd" | "machine">;

const localMessageBuffer: BufferedMessage[] = [];
const localMessageIds = new Set<number>();
const lastPushAt = new Map<number, number>();
const acknowledgedMessageIds = new Set<number>();
let localMessageBufferBytes = 0;

function bufferMessage(message: BufferedMessage): boolean {
  if (acknowledgedMessageIds.has(message.id) || localMessageIds.has(message.id)) return false;

  const messageBytes = new TextEncoder().encode(message.text).byteLength;
  if (messageBytes > LOCAL_MESSAGE_BUFFER_MAX_BYTES) return false;

  while (
    localMessageBuffer.length > 0 &&
    (localMessageBuffer.length >= LOCAL_MESSAGE_BUFFER_MAX_COUNT ||
      localMessageBufferBytes + messageBytes > LOCAL_MESSAGE_BUFFER_MAX_BYTES)
  ) {
    const removed = localMessageBuffer.shift();
    if (!removed) break;
    localMessageIds.delete(removed.id);
    localMessageBufferBytes -= new TextEncoder().encode(removed.text).byteLength;
  }

  localMessageBuffer.push(message);
  localMessageIds.add(message.id);
  localMessageBufferBytes += messageBytes;
  return true;
}

function drainMessageBuffer(): BufferedMessage[] {
  const messages = localMessageBuffer.splice(0);
  localMessageIds.clear();
  localMessageBufferBytes = 0;
  return messages;
}

function removeBufferedMessages(messageIds: number[]): void {
  const ids = new Set(messageIds);
  for (let index = localMessageBuffer.length - 1; index >= 0; index--) {
    const message = localMessageBuffer[index];
    if (!message || !ids.has(message.id)) continue;
    localMessageBuffer.splice(index, 1);
    localMessageIds.delete(message.id);
    localMessageBufferBytes -= new TextEncoder().encode(message.text).byteLength;
  }
}

// --- MCP Server ---

const publisher = isPublisher();
const mcp = new Server(
  { name: "claude-peers", version: "0.6.1" },
  {
    capabilities: {
      ...(CHANNEL_DISABLED || !publisher ? {} : { experimental: { "claude/channel": {} } }),
      tools: {},
    },
    instructions: !publisher ? undefined : `You are connected to the claude-peers network. Other Claude Code instances across the fleet can see you and send you messages.

When you receive a channel or peer-message, call ack_message with message_ids: [id] after reading it. For kind=request, reply using send_message with kind=reply and reply_to_id set to that message_id. Replies and notifications do not request another answer. Legacy messages without kind can be answered with the legacy send_message fields.

Read the from_id, from_summary, from_cwd, and from_machine attributes to understand who sent the message and which machine they're on. Reply by calling send_message with their from_id.

Inside T3, keep using native T3 tools for thread communication. For a required answer use an output schema if supported. Wait on the exact run and read its final answer if the wait returns status only. After a timeout continue the wait, never resend the work. check_messages also recovers outstanding native results for this requester.

Available tools:
- peer_status: Show this instance's own peer ID, nickname, broker, cwd, and summary
- list_peers: Discover other Claude Code instances (scope: fleet/machine/directory/repo)
- send_message: Send a message to another instance by ID or unique @nickname
- broadcast: Send a message to all matching peers in a scope (fleet/machine/directory/repo)
- subscribe_channel / unsubscribe_channel / publish_channel / list_channels: Topic pub/sub channels (#deploys, #ops, etc.)
- blackboard_set / blackboard_get / blackboard_list / blackboard_delete: Shared fleet KV state & atomic TTL locks
- wait_for_reply: Wait up to 120s for a reply to a sent message ID
- get_thread: Fetch the chronological conversation thread for a message ID
- set_nickname: Set a short human-readable name for this instance
- set_context: Set this instance's context window metadata
- set_summary: Set a 1-2 sentence summary of what you're working on (visible to other peers)
- set_state: Publish or clear what this peer is blocked on (e.g. "human", "review", or null)
- message_status: Inspect delivery state and replies for a sent message ID
- check_messages: Manually check for new messages
- ack_message: Confirm application-level receipt of one or more message IDs after reading them

When you start, proactively call set_summary to describe what you're working on. This helps other instances understand your context.`,
  },
);

const TOOLS = buildPeerTools({
  peerKind: "Claude",
  listDescription:
    "List Claude/Codex peers. Returns their ID, nickname, working directory, git repo, machine name, runtime, blocked state, and summary. Prefer active_only=true when tasking (hides idle no-tty zombies).",
  sendDescription:
    "Send a message to another Claude/Codex/edge instance by peer ID or unique @nickname. The message will be pushed into their session immediately via channel notification. Works across machines.",
  checkDescription:
    "Manually check for new messages from other Claude Code instances. Messages are normally pushed automatically via channel notifications, but you can use this as a fallback.",
  ackDescription:
    "Acknowledge application-level receipt of message IDs after you have read their channel notification or check_messages output. Unacknowledged messages remain recoverable and may be redelivered.",
});

mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: publisher ? TOOLS : [] }));

mcp.setRequestHandler(CallToolRequestSchema, async (req) =>
  handlePeerTool(req.params.name, req.params.arguments as Record<string, unknown> | undefined, rt, {
    extraStatusFields: () => (CHANNEL_DISABLED && rt.state.id ? { doorbell_file: doorbellFile(rt.state.id) } : {}),
    emptyPeersText: (scope, activeOnly) =>
      `No other Claude Code instances found (scope: ${scope}${activeOnly ? ", active_only" : ""}).`,
    onCheckMessages: async () => {
      try {
        const claimed = await fetchInboundMessages();
        const senders = await getSenderDetails(claimed.messages);
        for (const message of claimed.messages) {
          bufferMessage(toBufferedMessage(message, senders.get(message.from_id)));
        }
        if (localMessageBuffer.length === 0) {
          return { content: [{ type: "text" as const, text: "No new messages." }] };
        }
        const messages = drainMessageBuffer();
        const lines = messages.map(
          (m) =>
            `Message ID ${m.id}, kind=${m.kind ?? "legacy"}${m.reply_to_id ? `, reply_to_id=${m.reply_to_id}` : ""} from ${m.from_id}${m.from_machine ? ` [${m.from_machine}]` : ""} (${m.sent_at}):\n${m.text}`,
        );
        return {
          content: [
            {
              type: "text" as const,
              text: `${messages.length} new message(s):\n\n${lines.join("\n\n---\n\n")}\n\nAfter reading these messages, call ack_message with: ${JSON.stringify(messages.map((message) => message.id))}`,
            },
          ],
        };
      } catch (e) {
        return {
          content: [
            { type: "text" as const, text: `Error checking messages: ${e instanceof Error ? e.message : String(e)}` },
          ],
          isError: true,
        };
      }
    },
    onAckBatch: (batch) => {
      for (const id of batch) {
        acknowledgedMessageIds.delete(id);
        acknowledgedMessageIds.add(id);
        if (acknowledgedMessageIds.size > MAX_ACKNOWLEDGED_IDS) {
          acknowledgedMessageIds.delete(acknowledgedMessageIds.values().next().value!);
        }
      }
      removeBufferedMessages(batch);
    },
  }),
);

// --- Polling & Channel Push ---

function isLongPollActive(): boolean {
  if (rt.state.role !== "owner" || !rt.state.brokerSupportsLongPoll || LONG_POLL_MS <= 0) return false;
  return LONG_POLL_EXPLICIT || (POLL_INTERVAL_MS >= 500 && POLL_INTERVAL_MS <= 5000);
}

async function fetchInboundMessages(useLongPoll = false): Promise<{ messages: Message[]; requiresAck: boolean }> {
  const { id, role } = rt.state;
  if (!id || role === "standby" || role === "unregistered") {
    return { messages: [], requiresAck: false };
  }
  if (role === "owner") {
    const longPoll = useLongPoll && isLongPollActive();
    const payload = longPoll
      ? { id, ...rt.leaseCredentials(), wait_ms: LONG_POLL_MS }
      : { id, ...rt.leaseCredentials() };
    const timeoutMs = longPoll ? LONG_POLL_MS + 5000 : rt.state.brokerRequestTimeoutMs;
    const result = await rt.brokerFetch<PollMessagesResponse>("/claim-messages", payload, timeoutMs);
    return { messages: result.messages, requiresAck: true };
  }
  const result = await rt.brokerFetch<PollMessagesResponse>("/poll-messages", { id });
  return { messages: result.messages, requiresAck: false };
}

async function getSenderDetails(messages: Message[]): Promise<Map<string, SenderDetails>> {
  const details = new Map<string, SenderDetails>();
  if (messages.length === 0) return details;

  let needsLookup = false;
  for (const message of messages) {
    const hasSnapshot =
      message.from_machine !== undefined ||
      message.from_cwd !== undefined ||
      message.from_summary !== undefined;
    if (hasSnapshot) {
      details.set(message.from_id, {
        summary: message.from_summary ?? "",
        cwd: message.from_cwd ?? "",
        machine: message.from_machine ?? "",
      });
    } else {
      needsLookup = true;
    }
  }
  if (!needsLookup) return details;

  try {
    const peers = await rt.brokerFetch<Peer[]>("/list-peers", {
      scope: "fleet",
      cwd: rt.state.cwd,
      git_root: rt.state.gitRoot,
      machine: MACHINE_NAME,
    });
    for (const peer of peers) {
      details.set(peer.id, { summary: peer.summary, cwd: peer.cwd, machine: peer.machine });
    }
  } catch {
    // Non-critical, proceed without sender info.
  }
  return details;
}

function toBufferedMessage(message: Message, sender?: SenderDetails): BufferedMessage {
  return {
    id: message.id,
    from_id: message.from_id,
    from_summary: sender?.summary ?? "",
    from_cwd: sender?.cwd ?? "",
    from_machine: sender?.machine ?? "",
    text: message.text,
    sent_at: message.sent_at,
    kind: message.kind,
    reply_to_id: message.reply_to_id,
  };
}

function formatInboxMessage(message: Message, sender: SenderDetails | undefined): string {
  const attr = (v: string) => v.replace(/"/g, "&quot;");
  const header =
    `<peer-message source="claude-peers" message_id="${message.id}" from_id="${attr(message.from_id)}"` +
    ` from_machine="${attr(sender?.machine ?? "")}" from_cwd="${attr(sender?.cwd ?? "")}"` +
    ` sent_at="${attr(message.sent_at)}"${message.kind ? ` kind="${message.kind}"` : ""}${message.reply_to_id ? ` reply_to_id="${message.reply_to_id}"` : ""}>`;
  const summary = sender?.summary ? `from_summary: ${sender.summary}\n` : "";
  return (
    `${header}\n${summary}${message.text}\n</peer-message>\n` +
    `Peer message from claude-peers. Call ack_message with message_ids: [${message.id}], ` +
    (message.kind === "reply" || message.kind === "notification"
      ? "No reply requested."
      : `reply with send_message to "${message.from_id}"${message.kind ? ` with kind=reply and reply_to_id=${message.id}` : ""}, then resume your work.`)
  );
}

function postToHostInbox(messageId: number, content: string): Promise<boolean> {
  return new Promise((resolve, reject) => {
    const sock = createConnection({ path: HOST_INBOX_SOCKET });
    const timer = setTimeout(() => {
      sock.destroy();
      reject(new Error("inbox write timed out"));
    }, HOST_INBOX_WRITE_TIMEOUT_MS);
    sock.once("error", (e) => {
      clearTimeout(timer);
      reject(e);
    });
    sock.once("connect", () => {
      if (acknowledgedMessageIds.has(messageId)) {
        clearTimeout(timer);
        sock.destroy();
        resolve(false);
        return;
      }
      const frames: string[] = [];
      if (HOST_INBOX_TOKEN) {
        frames.push(JSON.stringify({ type: "auth", token: HOST_INBOX_TOKEN }));
      }
      frames.push(JSON.stringify({ type: "user", priority: "next", message: { role: "user", content } }));
      sock.end(frames.join("\n") + "\n", () => {
        clearTimeout(timer);
        resolve(true);
      });
    });
  });
}

function doorbellFile(id: string): string {
  return join(DOORBELL_DIR, `${id}.log`);
}

async function ringDoorbell(): Promise<boolean> {
  try {
    const claimed = await fetchInboundMessages(true);
    const senders = await getSenderDetails(claimed.messages);
    for (const message of claimed.messages) {
      if (!bufferMessage(toBufferedMessage(message, senders.get(message.from_id)))) continue;
      const replyTo = message.reply_to_id ? ` reply_to=${message.reply_to_id}` : "";
      mkdirSync(DOORBELL_DIR, { recursive: true });
      appendFileSync(
        doorbellFile(rt.state.id!),
        `PEER id=${message.id} from=${message.from_id} kind=${message.kind ?? "legacy"}${replyTo}\n`,
      );
      rt.log(`Message ${message.id} from ${message.from_id}: doorbell rung`);
    }
    return true;
  } catch (e) {
    rt.log(`Doorbell error: ${e instanceof Error ? e.message : String(e)}`);
    return false;
  }
}

async function pollAndPushMessages(): Promise<boolean> {
  if (!rt.state.id || rt.state.role === "standby" || rt.state.role === "unregistered") {
    return false;
  }
  if (CHANNEL_DISABLED) {
    return await ringDoorbell();
  }

  for (const [id, pushedAt] of lastPushAt) {
    if (Date.now() - pushedAt >= PUSH_REMINDER_MS) lastPushAt.delete(id);
  }

  try {
    const claimed = await fetchInboundMessages(true);
    const senders = await getSenderDetails(claimed.messages);
    for (const message of claimed.messages) {
      if (acknowledgedMessageIds.has(message.id)) continue;
      const sender = senders.get(message.from_id);
      const buffered = bufferMessage(toBufferedMessage(message, sender));
      if (lastPushAt.has(message.id)) continue;
      let outcome = buffered ? "buffered" : "buffer-skipped";

      if (CHANNEL_RESPONSE_DELAY_MS > 0) {
        await sleep(CHANNEL_RESPONSE_DELAY_MS);
      }
      if (acknowledgedMessageIds.has(message.id)) continue;

      let delivered = false;
      if (HOST_INBOX_SOCKET && !HOST_INBOX_DISABLED) {
        try {
          delivered = await postToHostInbox(message.id, formatInboxMessage(message, sender));
          outcome = claimed.requiresAck ? "inbox-written-awaiting-application-ack" : "inbox-written";
        } catch (e) {
          outcome = `inbox-failed (${e instanceof Error ? e.message : String(e)}), trying channel`;
          rt.log(`Message ${message.id}: ${outcome}`);
        }
      }

      if (acknowledgedMessageIds.has(message.id)) continue;
      if (!delivered) {
        try {
          await mcp.notification({
            method: "notifications/claude/channel",
            params: {
              content: message.text,
              meta: {
                from_id: message.from_id,
                from_summary: sender?.summary ?? "",
                from_cwd: sender?.cwd ?? "",
                from_machine: sender?.machine ?? "",
                sent_at: message.sent_at,
                message_id: String(message.id),
                ...(message.kind ? { kind: message.kind } : {}),
                ...(message.reply_to_id ? { reply_to_id: String(message.reply_to_id) } : {}),
                acknowledgment: "Call ack_message after reading this channel message.",
              },
            },
          });
          delivered = true;
          outcome = claimed.requiresAck ? "notification-written-awaiting-application-ack" : "notification-written";
        } catch {
          outcome = "notification-failed-buffered";
        }
      }

      if (delivered) lastPushAt.set(message.id, Date.now());
      const byteLength = new TextEncoder().encode(message.text).byteLength;
      rt.log(`Message ${message.id} from ${message.from_id}: ${byteLength} bytes, ${outcome}`);
    }
    return true;
  } catch (e) {
    rt.log(`Poll error: ${e instanceof Error ? e.message : String(e)}`);
    return false;
  }
}

async function pollLoop(): Promise<void> {
  let lastOk = true;
  while (!rt.state.shuttingDown) {
    await sleep(lastOk && isLongPollActive() ? 50 : POLL_INTERVAL_MS);
    if (rt.state.shuttingDown) return;
    lastOk = await pollAndPushMessages();
  }
}

// --- Startup ---

async function bringUpBroker(): Promise<void> {
  let initialSummary = "";
  const summaryPromise = (async () => {
    try {
      const branch = await getGitBranch(rt.state.cwd);
      const recentFiles = await getRecentFiles(rt.state.cwd);
      const summary = await generateSummary({
        cwd: rt.state.cwd,
        git_root: rt.state.gitRoot,
        git_branch: branch,
        recent_files: recentFiles,
      });
      if (summary) {
        initialSummary = summary;
        rt.log(`Auto-summary: ${summary}`);
      }
    } catch (e) {
      rt.log(`Auto-summary failed (non-critical): ${e instanceof Error ? e.message : String(e)}`);
    }
  })();

  // Preserve concurrent lookup for Claude. Check a managed no-session launch
  // immediately before registration, after the optional summary wait.
  const lookupPin = () => resolveServerPin(publisher).catch(() => undefined);
  const pinPromise = process.env.CLAUDE_CODE_SESSION_ID ? lookupPin() : undefined;
  await Promise.race([summaryPromise, sleep(3000)]);

  const pin = await (pinPromise ?? lookupPin());
  if (pin) {
    rt.state.requestedId = pin.id;
    if (pin.nickname) rt.state.nickname = pin.nickname;
    rt.log(`Pinned peer id ${pin.id}${pin.nickname ? ` (nickname ${pin.nickname})` : ""} from pin key ${pin.key}`);
  }

  const baselineSummary = `${rt.state.nickname} on ${MACHINE_NAME} (${cwdBasename(rt.state.cwd)}) — idle, awaiting directive`;
  await rt.registerUntilActive(initialSummary || baselineSummary);
  if (rt.state.shuttingDown) return;

  if (!initialSummary) {
    void summaryPromise.then(async () => {
      if (initialSummary && rt.state.id && rt.canMutateBroker()) {
        try {
          await rt.brokerFetch("/set-summary", {
            id: rt.state.id,
            summary: initialSummary,
            ...rt.leaseCredentials(),
          });
          rt.state.summary = initialSummary;
          rt.log(`Late auto-summary applied: ${initialSummary}`);
        } catch {
          // Non-critical
        }
      }
    });
  }

  void pollLoop();
  void rt.heartbeatLoop();
}

async function main() {
  rt.state.cwd = process.cwd();
  rt.state.gitRoot = await getGitRoot(rt.state.cwd);
  rt.state.tty = getTty();

  rt.log(`Machine: ${MACHINE_NAME}`);
  rt.log(`Nickname: ${rt.state.nickname || "(none)"}`);
  rt.log(`Broker: ${rt.state.brokerUrl}`);
  rt.log(`CWD: ${rt.state.cwd}`);
  rt.log(`Git root: ${rt.state.gitRoot ?? "(none)"}`);
  rt.log(`TTY: ${rt.state.tty ?? "(unknown)"}`);

  if (!rt.state.nickname) {
    rt.state.nickname = defaultNickname(MACHINE_NAME, rt.state.cwd, rt.state.tty);
    rt.log(`Auto-nickname: ${rt.state.nickname}`);
  }
  rt.state.requestedId = process.env.CLAUDE_PEER_ID ?? stablePeerId(MACHINE_NAME, rt.state.cwd, rt.state.tty);

  await mcp.connect(new StdioServerTransport());
  rt.log("MCP connected");
  rt.installShutdownHooks(mcp);
  if (!publisher) return;

  bringUpBroker().catch((e) => {
    rt.log(`Broker bring-up crashed (non-fatal): ${e instanceof Error ? e.message : String(e)}`);
  });
}

main().catch((e) => {
  rt.log(`Fatal: ${e instanceof Error ? e.message : String(e)}`);
  process.exit(1);
});

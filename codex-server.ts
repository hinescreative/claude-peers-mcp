#!/usr/bin/env bun
/**
 * codex-peers MCP server
 *
 * Lets Codex participate in the claude-peers broker using payload v2 leases,
 * non-blocking MCP startup, cross-platform parent death checks, and claim/ack delivery.
 *
 * Usage:
 *   codex mcp add codex-peers -- /path/to/bun /path/to/claude-peers-mcp/codex-server.ts
 */

import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { isPublisher } from "./shared/t3.ts";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { hostname } from "node:os";
import { getGitRoot, getTty, loadClaudePeersEnv, parseOptionalInt } from "./shared/core.ts";
import { buildPeerTools, createPeerRuntime, handlePeerTool } from "./shared/peer-server.ts";

const INHERITED_ENV = await loadClaudePeersEnv();
const BROKER_PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const BROKER_URL =
  process.env.CLAUDE_PEERS_BROKER_URL ?? INHERITED_ENV.CLAUDE_PEERS_BROKER_URL ?? `http://127.0.0.1:${BROKER_PORT}`;
const AUTH_TOKEN = process.env.CLAUDE_PEERS_TOKEN ?? INHERITED_ENV.CLAUDE_PEERS_TOKEN ?? "";
const MACHINE_NAME = process.env.CLAUDE_PEERS_MACHINE ?? INHERITED_ENV.CLAUDE_PEERS_MACHINE ?? hostname();
const CODEX_PEER_NAME = process.env.CODEX_PEER_NAME ?? "codex";

function stableIdPart(value: string): string {
  let hash = 2166136261;
  for (const ch of value) {
    hash ^= ch.charCodeAt(0);
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0).toString(36);
}

const rt = createPeerRuntime({
  logPrefix: "codex-peers",
  brokerUrl: BROKER_URL,
  authToken: AUTH_TOKEN,
  machineName: MACHINE_NAME,
  nickname: process.env.CODEX_PEER_NICKNAME ?? CODEX_PEER_NAME,
  summary:
    process.env.CODEX_PEER_SUMMARY ??
    "Codex peer: pragmatic coding/review agent reachable through the claude-peers broker.",
  contextWindow: parseOptionalInt(process.env.CODEX_PEER_CONTEXT_WINDOW ?? process.env.CLAUDE_PEERS_CONTEXT_WINDOW),
  contextUsed: parseOptionalInt(process.env.CODEX_PEER_CONTEXT_USED ?? process.env.CLAUDE_PEERS_CONTEXT_USED),
  contextNote: process.env.CODEX_PEER_CONTEXT_NOTE ?? process.env.CLAUDE_PEERS_CONTEXT_NOTE ?? "",
  runtime: () => "poll",
  unregisterOnExit: false,
});

const publisher = await isPublisher(BROKER_URL, true);
const mcp = new Server(
  { name: "codex-peers", version: "0.6.0" },
  {
    capabilities: { tools: {} },
    instructions: !publisher ? undefined : `You are connected to the claude-peers network as a Codex peer.

Use peer_status to see your own stable ID, list_peers to discover peers, check_messages to read incoming peer messages, ack_message to confirm receipt, send_message to reply (by ID or unique @nickname), broadcast to message a scope, subscribe_channel/publish_channel/list_channels for topic pub/sub, blackboard_set/get/list/delete for shared fleet KV & atomic locks, wait_for_reply to await an answer, get_thread to read conversation history, set_nickname to label yourself, set_context to publish context-window metadata, set_state to publish blocked status, message_status to inspect delivery/replies, and set_summary to keep your fleet status useful.

Codex does not receive Claude channel push notifications. You must explicitly call check_messages when you want to poll the peer inbox.`,
  },
);

const TOOLS = buildPeerTools({
  peerKind: "Codex",
  checkDescription: "Claim or poll this Codex peer's inbox for new messages.",
  ackDescription: "Acknowledge application-level receipt of message IDs returned by check_messages.",
});

mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: publisher ? TOOLS : [] }));
mcp.setRequestHandler(CallToolRequestSchema, async (req) =>
  handlePeerTool(req.params.name, req.params.arguments as Record<string, unknown> | undefined, rt, {
    extraStatusFields: () => ({ name: CODEX_PEER_NAME }),
  }),
);

async function bringUpBroker(): Promise<void> {
  await rt.registerUntilActive();
  if (rt.state.shuttingDown) return;
  void rt.heartbeatLoop();
}

async function main() {
  rt.state.cwd = process.cwd();
  rt.state.gitRoot = await getGitRoot(rt.state.cwd);
  rt.state.tty = getTty();
  rt.state.requestedId =
    process.env.CODEX_PEER_ID ?? `codex-${MACHINE_NAME}-${CODEX_PEER_NAME}-${stableIdPart(rt.state.cwd)}`;

  rt.log(`Machine: ${MACHINE_NAME}`);
  rt.log(`Broker: ${rt.state.brokerUrl}`);
  rt.log(`CWD: ${rt.state.cwd}`);
  rt.log(`Git root: ${rt.state.gitRoot ?? "(none)"}`);

  await mcp.connect(new StdioServerTransport());
  rt.log("MCP connected");
  rt.installShutdownHooks(mcp);
  if (!publisher) return;

  bringUpBroker().catch((e) => {
    rt.log(`Broker bring-up crashed (non-fatal): ${e instanceof Error ? e.message : String(e)}`);
  });
}

if (import.meta.main) {
  main().catch((e) => {
    rt.log(`Fatal: ${e instanceof Error ? e.message : String(e)}`);
    process.exit(1);
  });
}

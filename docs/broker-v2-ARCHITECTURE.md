# claude-peers-mcp Broker v0.5.0 Architecture

This document describes the modular v0.5.0 architecture of `claude-peers-mcp` across the Bun broker, shared core libraries, Claude/Codex MCP servers, Peers Mission Control dashboard, and CLI.

> For the legacy Cloudflare Durable Object worker subset (`cf-peers-broker`), see [`peers-broker-CONTRACT.md`](./peers-broker-CONTRACT.md).

---

## Module Layout

| Path | Responsibility |
|------|----------------|
| `broker.ts` | Entrypoint bundling bearer/admin auth (`CLAUDE_PEERS_TOKEN`, `CLAUDE_PEERS_TOKENS`, `CLAUDE_PEERS_TOKENS_FILE`, `CLAUDE_PEERS_ADMIN_TOKEN`), in-memory `WaiterHub`, `EventHub` (`GET /events` SSE), `createWakeTracker` (`wake_stats`), HTTP router, and maintenance intervals (`BROKER_VERSION = "0.5.0"`). |
| `broker/db.ts` | SQLite schema, migrations, peer/lease queries, `channel_subscriptions`, `kv_store` (CAS + TTL), shared SQL column constants (`MESSAGE_COLUMNS`, `PEER_IDENTITY_COLUMNS`), health stats, and stale peer reaping (preserving undelivered mail). |
| `broker/handlers.ts` | HTTP route handlers for registration, v2 leases, delivery, `@nickname` resolution, threads, `/wait-for-reply`, broadcasts, Topic Pub/Sub channels, Fleet Blackboard KV/locks, dead-letter recovery, and recent feed. |
| `shared/core.ts` | Shared cross-platform runtime helpers (`userHome()`, `pidAlive()`, `parentProcessChanged()`, `loadClaudePeersEnv()`), constant-time auth & `readLimitedJson()`, peer identity formatting, T3 pins (`resolvePin()`), and OpenAI auto-summary. |
| `shared/peer-server.ts` | Shared MCP peer server engine (`createPeerRuntime()`, `buildPeerTools()`, `handlePeerTool()`, v1/v2 messaging, Topic Channels & Fleet Blackboard MCP tools, long-poll capability probing, and clean shutdown hooks) used by both `server.ts` and `codex-server.ts`. |
| `shared/hosted-inbox.ts` | Shared hosted inbox edge daemon runtime (`Mailbox`, `storeClaimed`, `runHostedInbox`) used by `butler-inbox-edge.ts` and `links-inbox-edge.ts` with Windows-safe permission checks. |
| `shared/types.ts` | Shared TypeScript API contracts across broker, MCP servers, dashboard, and CLI (including SSE `FleetEvent`, Channels, and Blackboard KV types). |
| `server.ts` | Claude Code MCP stdio server (`v0.5.0`) adding `claude/channel` & host-inbox push notifications, local bounded push buffer, doorbell fallback, auto-negotiated long-polling, auto-summary, pins, and clean `/unregister` on exit. |
| `codex-server.ts` | Concise Codex CLI MCP stdio server (`v0.5.0`) running on `shared/peer-server.ts` (`runtime: "poll"`, preserving its peer row on exit). |
| `dashboard-server.ts` | Local/authenticated **Peers Mission Control** HTTP + SSE (`/api/events`) proxy with optional bearer token (`CLAUDE_PEERS_DASHBOARD_TOKEN`), Cloudflare Access JWKS validation, and graceful pre-v0.5 broker fallbacks. |
| `cli.ts` | CLI utility supporting human-readable and `--json` output across peer, messaging, thread, `stream` (live SSE), `channels`, `publish`, `kv`, dead-letter, metrics, diagnostic, and broker lifecycle commands. |
| `tests/*` & `docs/grok-edge.md` | Isolated integration/unit test suite (`tests/`) and documentation (`docs/`). |

---

## Security Model

1. **Constant-Time Authentication:** Bearer tokens are hashed and compared via constant-time equality (`constantTimeTokenEqual` / `matchesAnyTokenHash`) to avoid timing side channels.
2. **Tiered Admin Controls:** All mutating/query POST routes and `/metrics` require standard peer authentication when tokens are configured. Privileged maintenance operations such as `/dead-letters` require `CLAUDE_PEERS_ADMIN_TOKEN` (returning HTTP `403` to non-admin peer tokens when an admin token set is configured; falling back to standard broker auth only when no admin token is set).
3. **Bounded Request Bodies:** Edge servers (`grok-edge.ts`, `lead-wake-edge.ts`) and broker handlers enforce bounded JSON body parsing (`readLimitedJson`) via `BodyError`.
4. **Hardened Dashboard & Edge Posture:** Dashboard DOM updates avoid raw HTML injection (`innerHTML`), `grok-edge.ts` `/health` redacts upstream broker URLs, and `dashboard-server.ts` supports both static dashboard tokens and Cloudflare Access JWT verification (`CLAUDE_PEERS_CF_ACCESS_TEAM_DOMAIN` + `CLAUDE_PEERS_CF_ACCESS_AUD`).

---

## Durable v2 Delivery Protocol & Real-Time Waiters

### Message Lifecycle

- **Idempotency & Threading:** Senders attach `client_message_id`, `reply_to_id`, `kind`, and sender metadata snapshots. Duplicate `(from_id, client_message_id)` submissions resolve idempotently without duplicate rows.
- **Nickname Routing:** Recipients can be targeted by exact `peer_id` or `@nickname` (resolved inside `broker/db.ts`).
- **Stale Reap Preservation:** When stale peer leases expire, peer rows are cleaned up without discarding undelivered inbox mail addressed to their durable IDs.
- **Claim / Ack / Status:** Clients can poll destructively (legacy v1) or claim with leases (`claim-messages` -> `ack-messages`), inspect delivery progress via `POST /message-status`, and retrieve full conversations via `POST /thread`.
- **Dead-Letter Queue (DLQ):** Messages exceeding `CLAUDE_PEERS_MAX_DELIVERY_ATTEMPTS` transition out of active delivery into `dead_lettered` state. Operators can inspect (`list`), requeue (`replay`), or purge (`discard`) them via `POST /dead-letters` (or Dashboard Ops / `cli.ts dead-letters`).

### Long-Poll Auto-Negotiation

1. On startup and heartbeat/capability checks, `server.ts` inspects `/capabilities` (checking for long-poll support).
2. When supported by the broker (and when the poll interval stays within `500ms`–`5000ms`, or whenever `CLAUDE_PEERS_LONG_POLL_MS` is explicitly set > `0`), `server.ts` passes `wait_ms` on `/poll-messages` / `/claim-messages` requests.
3. Inside `broker.ts`, `WaiterHub` parks the request in memory and resolves immediately when a matching message is enqueued—cutting delivery latency from periodic poll intervals down to near-instant wakeups without busy looping.
4. For older pre-v0.4 brokers that omit long-poll capabilities, clients fall back seamlessly to standard short-polling without errors or dropped messages.
5. Similarly, `POST /wait-for-reply` uses `WaiterHub.notifyReply` to block (up to `wait_ms`) until a reply referencing the target message ID arrives.

---

## HTTP API Reference (v0.4.0 & v0.5.0 Additions)

In addition to core v1/v2 routes (`/health`, `/capabilities`, `/register`, `/heartbeat`, `/unregister`, `/set-state`, `/list-peers`, `/send-message`, `/poll-messages`, `/claim-messages`, `/ack-messages`, `/message-status`), `broker/handlers.ts` and `broker.ts` serve:

| Endpoint | Auth | Purpose |
|----------|------|---------|
| `GET /events` | Broker token (when enabled) | **v0.5.0 Real-time SSE Fleet Event Bus.** Streams `hello` (version + recent replay ring) followed by live `peer.*`, `message.*`, `channel.*`, and `kv.*` events with 20s `: keepalive` heartbeats. |
| `GET /metrics` | Broker token (when enabled) | Returns runtime telemetry JSON: `version`, `uptime_s`, peer/lease/channel/KV/SSE-subscriber counts, unread/dead-letter/total message counts, SQLite `db_size_bytes`, delivery `counters` (`sent`, `broadcast`, `published`, `claimed`, `acked`), `wake_stats`, and active `waiters`. |
| `POST /channel-subscribe` / `/channel-unsubscribe` | Broker token | Subscribe or unsubscribe a `peer_id` from a normalized topic `#channel` (auto-cleaned on `/unregister` or stale reap). |
| `POST /channel-publish` | Broker token | Fan out a `[#channel]` tagged message to all active subscribers of `channel` (waking long-poll waiters immediately). |
| `POST /channels` | Broker token | Lists active topic channels, subscribers, and message counts. |
| `POST /kv-set` / `/kv-get` / `/kv-list` / `/kv-delete` | Broker token (admin bypasses owner delete fence) | **v0.5.0 Ephemeral Fleet Blackboard.** Shared SQLite KV store for short-lived coordination signals, handoff pointers, and TTL mutexes (`if_absent` `409` on contention, `expected_version` CAS `409`, `ttl_ms` expiration, owner-fenced delete). **Boundary:** Strictly ephemeral — never competes with Tier-1 Git memory or Tier-2 `tsearch`; git worktrees + PRs remain the primary concurrency model when agents edit the same repo. |
| `POST /thread` | Broker token | Given `{ message_id }`, returns `{ found, root_id, root, messages }` spanning the entire reply thread. |
| `POST /wait-for-reply` | Broker token | Given `{ message_id, wait_ms? }`, waits for an inbound reply referencing `message_id` and returns `{ found, message_id, replied, replies, status }`. |
| `POST /broadcast` | Broker token | Fans out a message across `{ fleet, machine, directory, repo }` with optional `active_only`, `runtime`, `kind`, and scoping metadata; returns `{ ok, sent_count, recipients }`. |
| `POST /recent-messages` | Broker token | Returns filtered recent message summaries (`{ limit?, peer_id?, unread_only? }`) for dashboard Ops telemetry and debugging. |
| `POST /dead-letters` | Admin token (falls back to broker token if unset) | Supports `{ action: "list" \| "replay" \| "discard", to_id?, message_ids?, limit? }`. |

---

## Windows Compatibility

- **Home Directory Discovery:** `userHome()` resolves `USERPROFILE` / `HOMEDRIVE`+`HOMEPATH` / `os.homedir()` cleanly across Windows and POSIX.
- **Process Liveness:** `pidAlive()` uses `process.kill(pid, 0)` directly and treats `EPERM` as alive (never issuing POSIX-only `SIGHUP`, which fails on Windows with `ENOSYS`).
- **Clean Shutdown:** Both `server.ts` and `codex-server.ts` hook `stdin` `end`/`close` and `mcp.onclose` via `shared/peer-server.ts` (`server.ts` sends `/unregister`, while `codex-server.ts` intentionally preserves its peer row) so processes shut down cleanly on Windows where `SIGTERM` traps are unreliable.
- **Filesystem Permissions:** POSIX `0o077` mode checks in edge daemons (`shared/hosted-inbox.ts`) and token files are guarded with `process.platform !== "win32"` because NTFS reports synthetic mode bits.
- **CLI Broker Stop:** `cli.ts kill-broker` works cross-platform via local PID / process handling without relying solely on POSIX shell tools.

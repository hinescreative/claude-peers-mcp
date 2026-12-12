import { defaultNickname, parseOptionalInt, PEER_ID_RE } from "../shared/core.ts";
import type {
  AckMessagesRequest,
  AckMessagesResponse,
  BroadcastRequest,
  BroadcastResponse,
  ChannelPublishRequest,
  ChannelPublishResponse,
  ChannelsResponse,
  ChannelSubscribeRequest,
  ChannelSubscribeResponse,
  ChannelSummary,
  ClaimMessagesRequest,
  ClaimMessagesResponse,
  DeadLettersRequest,
  DeadLettersResponse,
  FleetEventType,
  HeartbeatRequest,
  KvDeleteRequest,
  KvDeleteResponse,
  KvEntry,
  KvGetResponse,
  KvListResponse,
  KvSetRequest,
  KvSetResponse,
  LeaseCredentials,
  ListPeersRequest,
  Message,
  MessageKind,
  MessageStatusRequest,
  MessageStatusResponse,
  Peer,
  PollMessagesRequest,
  PollMessagesResponse,
  RecentMessageSummary,
  RecentMessagesResponse,
  RegisterRequest,
  RegisterResponse,
  SendMessageRequest,
  SetContextRequest,
  SetNicknameRequest,
  SetStateRequest,
  SetSummaryRequest,
  ThreadResponse,
  UnregisterRequest,
  WaitForReplyResponse,
} from "../shared/types.ts";
import { PEER_IDENTITY_COLUMNS, type BrokerDb } from "./db.ts";

export class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly details?: Record<string, unknown>,
  ) {
    super(message);
  }
}

export interface WaiterHubLike {
  waitForMessage(peerId: string, waitMs: number): Promise<void>;
  notifyMessage(peerId: string): void;
  waitForReply(messageId: number, waitMs: number): Promise<void>;
  notifyReply(messageId: number): void;
}

interface PeerLease {
  peer_id: string;
  instance_id: string;
  lease_id: string;
  expires_at: string;
  created_at: string;
  updated_at: string;
}

type PeerIdentity = Pick<
  Peer,
  | "nickname"
  | "summary"
  | "context_window"
  | "context_used"
  | "context_note"
  | "parent_id"
  | "runtime"
  | "blocked_on"
  | "blocked_since"
> & { rings?: unknown };

export interface BrokerHandlersDeps {
  dbCtx: BrokerDb;
  waiters: WaiterHubLike;
  wake: {
    recordOutcome: (outcome: string | undefined) => void;
    forwardWake: (
      url: string,
      body: {
        to_id: string;
        from_id: string;
        kind: string;
        message_id: number;
        cwd: string | null;
        machine: string | null;
      },
    ) => Promise<"sent" | "failed" | "no-route">;
    getWakeStats: () => { sent: number; failed: number; no_route: number; unconfigured: number };
  };
  hasAdminTokens: () => boolean;
  emitEvent?: (type: FleetEventType, data: Record<string, unknown>) => void;
  config: {
    leaseTtlMs: number;
    visibilityTimeoutMs: number;
    maxDeliveryAttempts: number;
    claimBatchSize: number;
    leadWakeUrl: () => string;
  };
}

const MAX_PEER_ID_LENGTH = 64;
const INSTANCE_SUFFIX_MIN = 4;
const INSTANCE_SUFFIX_MAX = 8;

function instanceSuffix(instanceId: string, length: number): string {
  let hash = 0x811c9dc5;
  for (let i = 0; i < instanceId.length; i++) {
    hash ^= instanceId.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, "0").slice(0, length);
}

function suffixedPeerId(base: string, instanceId: string, length: number): string {
  const room = MAX_PEER_ID_LENGTH - length - 1;
  return `${base.slice(0, room)}-${instanceSuffix(instanceId, length)}`;
}

function leaseFingerprint(leaseId: string): string {
  return new Bun.CryptoHasher("sha256").update(leaseId).digest("hex");
}

function leaseIsExpired(lease: PeerLease, now = Date.now()): boolean {
  const expiresAt = Date.parse(lease.expires_at);
  return !Number.isFinite(expiresAt) || expiresAt <= now;
}

function normalizeInstanceId(instanceId: unknown): string | null {
  if (typeof instanceId !== "string") return null;
  const trimmed = instanceId.trim();
  return /^[a-zA-Z0-9][a-zA-Z0-9._:-]{2,127}$/.test(trimmed) ? trimmed : null;
}

function normalizeRequestedId(id: unknown): string | null {
  if (typeof id !== "string") return null;
  const trimmed = id.trim();
  return PEER_ID_RE.test(trimmed) ? trimmed : null;
}

function trimString(value: unknown, maxLen: number): string {
  return typeof value === "string" ? value.trim().slice(0, maxLen) : "";
}

function normalizeRuntime(value: unknown): string | null {
  const trimmed = trimString(value, 32);
  return trimmed && /^[a-zA-Z0-9_-]+$/.test(trimmed) ? trimmed : null;
}

function normalizeRings(value: unknown): string | null {
  let arr: unknown[] | null = Array.isArray(value) ? value : null;
  if (!arr && typeof value === "string" && value.trim()) {
    try {
      const parsed = JSON.parse(value);
      if (Array.isArray(parsed)) arr = parsed;
    } catch {
      return null;
    }
  }
  if (!arr) return null;
  const nums = arr.filter((v): v is number => typeof v === "number" && Number.isInteger(v) && v >= 0 && v <= 3);
  return nums.length ? JSON.stringify(nums) : null;
}

function normalizeBlockedOn(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim().slice(0, 128);
  return trimmed === "" ? null : trimmed;
}

function decodeRings(raw: unknown): number[] | null {
  let arr: unknown[] | null = Array.isArray(raw) ? raw : null;
  if (!arr && typeof raw === "string" && raw) {
    try {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) arr = parsed;
    } catch {
      return null;
    }
  }
  return arr
    ? arr.filter((v): v is number => typeof v === "number" && Number.isInteger(v) && v >= 0 && v <= 3)
    : null;
}

function decodePeer(row: Peer & { instance_id?: unknown; rings?: unknown }): Peer {
  const { instance_id: _instanceId, ...publicPeer } = row;
  return { ...publicPeer, rings: decodeRings(row.rings) };
}

function messageState(row: {
  dead_lettered: number;
  delivered: number;
  claim_expires_at: string | null;
}): "queued" | "claimed" | "delivered" | "dead_lettered" {
  if (row.dead_lettered) return "dead_lettered";
  if (row.delivered) return "delivered";
  if (row.claim_expires_at && row.claim_expires_at > new Date().toISOString()) return "claimed";
  return "queued";
}

function normalizePositiveIds(raw: unknown[], max: number): number[] {
  return [
    ...new Set(raw.filter((id): id is number => typeof id === "number" && Number.isSafeInteger(id) && id > 0)),
  ].slice(0, max);
}

function parsePositiveId(raw: unknown, errorMessage: string): number {
  const id = typeof raw === "number" ? raw : Number(raw);
  if (!Number.isSafeInteger(id) || id <= 0) throw new HttpError(400, errorMessage);
  return id;
}

function normalizeChannel(raw: unknown): string {
  if (typeof raw !== "string") throw new HttpError(400, "channel must be a string");
  const clean = raw.trim().replace(/^#+/, "").toLowerCase();
  if (!/^[a-z0-9][a-z0-9._-]{0,63}$/.test(clean)) {
    throw new HttpError(400, "invalid channel name (use 1-64 chars: a-z, 0-9, ., _, -)");
  }
  return clean;
}

function normalizeKvKey(raw: unknown): string {
  if (typeof raw !== "string") throw new HttpError(400, "key must be a string");
  const clean = raw.trim();
  if (!/^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$/.test(clean)) {
    throw new HttpError(400, "invalid blackboard key (use 1-128 chars: a-z, A-Z, 0-9, ., _, :, /, -)");
  }
  return clean;
}

function compactPreview(text: string): string {
  const compact = (text || "").replace(/\s+/g, " ").trim();
  return compact.length > 240 ? `${compact.slice(0, 239)}…` : compact;
}

export function createBrokerHandlers({ dbCtx, waiters, wake, hasAdminTokens, emitEvent, config }: BrokerHandlersDeps) {
  const { db, stmts, peerIsStale, touchPeer, cleanStalePeers } = dbCtx;
  const emit = (type: FleetEventType, data: Record<string, unknown>) => {
    try {
      emitEvent?.(type, data);
    } catch {
      // Never fail a broker mutation due to an event listener
    }
  };

  const counters = { sent: 0, broadcast: 0, published: 0, claimed: 0, acked: 0 };

  function getPeerLease(id: string): PeerLease | null {
    return stmts.selectPeerLease.get(id) as PeerLease | null;
  }

  function requireLeaseOwner(id: string, credentials: LeaseCredentials, isAdmin = false): PeerLease | null {
    const lease = getPeerLease(id);
    if (!lease || isAdmin) return lease;
    if (
      leaseIsExpired(lease) ||
      credentials.instance_id !== lease.instance_id ||
      credentials.lease_id !== lease.lease_id
    ) {
      throw new HttpError(409, "peer lease conflict");
    }
    return lease;
  }

  function extendLease(lease: PeerLease, now = new Date()): string {
    const expiresAt = new Date(now.getTime() + config.leaseTtlMs).toISOString();
    const result = stmts.renewPeerLease.run(expiresAt, now.toISOString(), lease.peer_id, lease.instance_id, lease.lease_id);
    if (result.changes !== 1) throw new HttpError(409, "peer lease conflict");
    return expiresAt;
  }

  function liveLeaseFor(id: string): PeerLease | null {
    const lease = getPeerLease(id);
    return lease && !leaseIsExpired(lease) ? lease : null;
  }

  function resolveRegistrationId(base: string, instanceId: string): string {
    for (let length = INSTANCE_SUFFIX_MIN; length <= INSTANCE_SUFFIX_MAX; length++) {
      const candidate = suffixedPeerId(base, instanceId, length);
      const lease = liveLeaseFor(candidate);
      if (lease && lease.instance_id === instanceId) return candidate;
    }
    const baseLease = liveLeaseFor(base);
    if (!baseLease || baseLease.instance_id === instanceId) return base;
    for (let length = INSTANCE_SUFFIX_MIN; length <= INSTANCE_SUFFIX_MAX; length++) {
      const candidate = suffixedPeerId(base, instanceId, length);
      const lease = liveLeaseFor(candidate);
      if (!lease || lease.instance_id === instanceId) return candidate;
    }
    throw new HttpError(409, `no free peer id available for base ${base}`);
  }

  function replacePeerRegistration(
    body: RegisterRequest,
    id: string,
    payloadVersion: number,
    instanceId: string | null,
  ): void {
    const nickname = trimString(body.nickname, 64);
    const contextWindow = parseOptionalInt(body.context_window);
    const contextUsed = parseOptionalInt(body.context_used);
    const contextNote = trimString(body.context_note, 120);
    const tier = body.tier === "staging" || body.tier === "infrastructure" ? body.tier : "production";
    const now = new Date().toISOString();
    const machine = body.machine || "unknown";
    stmts.insertSeenId.run(id, now);

    const priorById = db
      .query(`SELECT ${PEER_IDENTITY_COLUMNS} FROM peers WHERE id = ?`)
      .get(id) as PeerIdentity | null;
    const existing = db
      .query(`SELECT id, ${PEER_IDENTITY_COLUMNS} FROM peers WHERE pid = ? AND machine = ? AND id <> ?`)
      .get(body.pid, machine, id) as (PeerIdentity & { id: string }) | null;

    stmts.deletePeer.run(id);
    if (existing) {
      stmts.deletePeerLease.run(existing.id);
      stmts.deletePeer.run(existing.id);
    }

    const prior = priorById ?? existing;
    const carriedNickname =
      nickname === "" || nickname === defaultNickname(machine, body.cwd, body.tty ?? null)
        ? (prior?.nickname ?? nickname)
        : nickname;
    const parentId = trimString(body.parent_id, 64) || prior?.parent_id || null;
    const rings =
      normalizeRings(body.rings) ?? (typeof prior?.rings === "string" ? prior.rings : normalizeRings(prior?.rings));

    stmts.insertPeer.run(
      id,
      carriedNickname,
      contextWindow ?? prior?.context_window ?? null,
      contextUsed ?? prior?.context_used ?? null,
      contextNote === "" ? (prior?.context_note ?? "") : contextNote,
      tier,
      payloadVersion,
      instanceId,
      body.pid,
      body.cwd,
      body.git_root,
      body.tty,
      machine,
      body.summary ? body.summary : (prior?.summary ?? ""),
      now,
      now,
      parentId,
      normalizeRuntime(body.runtime),
      rings,
      prior?.blocked_on ?? null,
      prior?.blocked_since ?? null,
    );
  }

  const registerTx = db.transaction((body: RegisterRequest): RegisterResponse => {
    cleanStalePeers();

    const id = normalizeRequestedId(body.requested_id);
    if (!id) throw new HttpError(400, "register requires a valid requested_id");
    const rawVer = typeof body.payload_version === "number" ? body.payload_version : Number(body.payload_version);
    const payloadVersion = Number.isInteger(rawVer) && rawVer > 0 ? rawVer : 1;
    const usesLeaseProtocol = payloadVersion >= 2;
    const instanceId = usesLeaseProtocol ? normalizeInstanceId(body.instance_id) : null;
    if (usesLeaseProtocol && !instanceId) {
      throw new HttpError(400, "payload version 2 requires a valid instance_id");
    }

    const machine = body.machine || "unknown";
    const lineage = db
      .query("SELECT id FROM peers WHERE pid = ? AND machine = ? AND id <> ?")
      .get(body.pid, machine, id) as { id: string } | null;
    if (lineage) {
      const lineageLease = getPeerLease(lineage.id);
      if (lineageLease && !leaseIsExpired(lineageLease) && (!instanceId || lineageLease.instance_id !== instanceId)) {
        throw new HttpError(409, "process lineage is owned by another peer lease");
      }
    }

    const effectiveId = usesLeaseProtocol && instanceId ? resolveRegistrationId(id, instanceId) : id;
    const currentLease = getPeerLease(effectiveId);
    if (!usesLeaseProtocol) {
      if (currentLease && !leaseIsExpired(currentLease)) {
        throw new HttpError(409, "peer id is owned by a leased runtime");
      }
      if (currentLease) stmts.deletePeerLease.run(id);
      replacePeerRegistration(body, id, payloadVersion, null);
      return { id };
    }

    if (currentLease && !leaseIsExpired(currentLease)) {
      if (currentLease.instance_id !== instanceId || body.lease_id !== currentLease.lease_id) {
        throw new HttpError(409, "peer lease conflict");
      }
      replacePeerRegistration(body, effectiveId, payloadVersion, instanceId);
      return {
        id: effectiveId,
        role: "owner",
        lease_id: currentLease.lease_id,
        lease_expires_at: extendLease(currentLease),
      };
    }

    if (currentLease) stmts.deletePeerLease.run(effectiveId);
    replacePeerRegistration(body, effectiveId, payloadVersion, instanceId);

    const now = new Date();
    const leaseId = crypto.randomUUID();
    const leaseExpiresAt = new Date(now.getTime() + config.leaseTtlMs).toISOString();
    stmts.insertPeerLease.run(effectiveId, instanceId, leaseId, leaseExpiresAt, now.toISOString(), now.toISOString());
    return { id: effectiveId, role: "owner", lease_id: leaseId, lease_expires_at: leaseExpiresAt };
  });

  function handleRegister(body: RegisterRequest): RegisterResponse {
    const res = registerTx(body);
    emit("peer.registered", {
      id: res.id,
      machine: body.machine || "unknown",
      nickname: trimString(body.nickname, 64) || undefined,
      runtime: normalizeRuntime(body.runtime),
      role: res.role ?? "legacy",
    });
    return res;
  }

  function handleHeartbeat(body: HeartbeatRequest): { ok: boolean; found: boolean } {
    const lease = requireLeaseOwner(body.id, body);
    const nowDate = new Date();
    const now = nowDate.toISOString();
    const window = body.context_window !== undefined ? parseOptionalInt(body.context_window) : undefined;
    const used = body.context_used !== undefined ? parseOptionalInt(body.context_used) : undefined;
    const result =
      window !== undefined || used !== undefined
        ? stmts.updateHeartbeatContext.run(now, window ?? null, used ?? null, body.id)
        : stmts.updateLastSeen.run(now, body.id);
    if (result.changes > 0 && lease) extendLease(lease, nowDate);
    return { ok: true, found: result.changes > 0 };
  }

  function handleSetState(body: SetStateRequest, isAdmin = false): { ok: boolean; found: boolean } {
    requireLeaseOwner(body.id, body, isAdmin);
    const blockedOn = body.blocked_on === undefined ? undefined : normalizeBlockedOn(body.blocked_on);
    const blockedSince =
      body.blocked_since === undefined
        ? undefined
        : trimString(body.blocked_since, 64) || null;
    const row = db
      .query("SELECT blocked_on, blocked_since FROM peers WHERE id = ?")
      .get(body.id) as { blocked_on: string | null; blocked_since: string | null } | null;
    if (!row) return { ok: false, found: false };
    const nextOn = blockedOn === undefined ? row.blocked_on : blockedOn;
    const nextSince =
      blockedSince !== undefined
        ? blockedSince
        : blockedOn === undefined
          ? row.blocked_since
          : blockedOn
            ? new Date().toISOString()
            : null;
    const result = stmts.updateState.run(nextOn, nextSince, body.id);
    if (result.changes > 0) {
      emit("peer.state", { id: body.id, blocked_on: nextOn, blocked_since: nextSince });
    }
    return { ok: true, found: result.changes > 0 };
  }

  function handleSetSummary(body: SetSummaryRequest, isAdmin = false): void {
    requireLeaseOwner(body.id, body, isAdmin);
    stmts.updateSummary.run(body.summary, body.id);
    emit("peer.updated", { id: body.id, field: "summary" });
  }

  function handleSetNickname(body: SetNicknameRequest, isAdmin = false): { ok: boolean; error?: string } {
    requireLeaseOwner(body.id, body, isAdmin);
    const nick = trimString(body.nickname, 64);
    const result = stmts.updateNickname.run(nick, body.id);
    if (result.changes > 0) emit("peer.updated", { id: body.id, field: "nickname", nickname: nick });
    return result.changes === 0 ? { ok: false, error: "peer not found or stale" } : { ok: true };
  }

  function handleSetContext(body: SetContextRequest, isAdmin = false): void {
    requireLeaseOwner(body.id, body, isAdmin);
    stmts.updateContext.run(
      parseOptionalInt(body.context_window),
      parseOptionalInt(body.context_used),
      trimString(body.context_note, 120),
      body.id,
    );
    emit("peer.updated", { id: body.id, field: "context" });
  }

  function handleListPeers(body: ListPeersRequest): Peer[] {
    cleanStalePeers();

    let peers: Peer[];
    switch (body.scope) {
      case "machine":
        peers = (body.machine ? stmts.selectPeersByMachine.all(body.machine) : stmts.selectAllPeers.all()) as Peer[];
        break;
      case "directory":
        peers = stmts.selectPeersByDirectory.all(body.cwd) as Peer[];
        break;
      case "repo":
        peers = (body.git_root
          ? stmts.selectPeersByGitRoot.all(body.git_root)
          : stmts.selectPeersByDirectory.all(body.cwd)) as Peer[];
        break;
      default:
        peers = stmts.selectAllPeers.all() as Peer[];
    }

    if (body.exclude_id) peers = peers.filter((p) => p.id !== body.exclude_id);
    if (body.active_only) {
      const idleRe = /idle,?\s*awaiting directive/i;
      peers = peers.filter((p) => !((!p.tty || p.tty === "null") && idleRe.test(p.summary || "")));
    }
    return peers.map(decodePeer);
  }

  function nicknameKey(name: string): string {
    return name.trim().normalize("NFKC").toLowerCase();
  }

  function resolveRecipient(rawTarget: string): { id: string; nickname?: string } {
    const trimmed = rawTarget.trim();
    const explicitNick = trimmed.startsWith("@");
    const lookup = explicitNick ? trimmed.slice(1).trim() : trimmed;
    if (!lookup) throw new HttpError(400, explicitNick ? "invalid @nickname target" : "invalid recipient");

    if (!explicitNick && (stmts.selectPeerId.get(trimmed) || stmts.selectSeenId.get(trimmed))) {
      return { id: trimmed };
    }
    const key = nicknameKey(lookup);
    const matches = (stmts.selectNicknamedPeers.all() as { id: string; nickname: string }[]).filter(
      (peer) => nicknameKey(peer.nickname) === key,
    );
    if (matches.length === 1) return { id: matches[0]!.id, nickname: matches[0]!.nickname };
    if (matches.length > 1) {
      throw new HttpError(
        409,
        `nickname "${trimmed}" names ${matches.length} peers (${matches.map((m) => m.id).join(", ")}); send to one peer id`,
      );
    }
    throw new HttpError(
      404,
      `no peer named "${trimmed}": nobody is registered under that id or nickname; send to the seat's id (list_peers shows ids)`,
    );
  }

  const sendMessage = db.transaction((input: SendMessageRequest) => {
    if (
      !input ||
      typeof input.from_id !== "string" ||
      typeof input.to_id !== "string" ||
      typeof input.text !== "string" ||
      !input.text.trim() ||
      Buffer.byteLength(input.text) > 65536
    ) {
      throw new HttpError(400, "send requires sender, recipient and nonempty text up to 64 KiB");
    }
    const kind = input.kind ?? (input.reply_to_id !== undefined ? "reply" : "request");
    if (!["request", "reply", "notification"].includes(kind)) throw new HttpError(400, "invalid message kind");
    const replyTo = input.reply_to_id ?? null;
    if ((kind === "reply" && (!Number.isSafeInteger(replyTo) || Number(replyTo) < 1)) || (kind !== "reply" && replyTo !== null)) {
      throw new HttpError(400, "reply requires a positive reply_to_id; other kinds cannot set it");
    }
    const clientId = input.client_message_id ?? null;
    if (clientId !== null && (typeof clientId !== "string" || !clientId.trim() || clientId.length > 128)) {
      throw new HttpError(400, "invalid client_message_id");
    }
    requireLeaseOwner(input.from_id, input);

    const existing =
      clientId !== null
        ? (stmts.selectMessageByClientId.get(input.from_id, clientId) as {
            id: number;
            to_id: string;
            text: string;
            kind: string;
            reply_to_id: number | null;
          } | null)
        : null;

    const recipient = resolveRecipient(input.to_id);
    const targetId = recipient.id;
    const resolvedFrom = recipient.nickname ? input.to_id : undefined;
    const before = db.query("SELECT id, cwd, machine FROM peers WHERE id = ?").get(targetId) as {
      id: string;
      cwd: string;
      machine: string;
    } | null;

    cleanStalePeers(existing?.id);
    requireLeaseOwner(input.from_id, input);

    const body: SendMessageRequest = targetId === input.to_id ? input : { ...input, to_id: targetId };
    const resolvedToId = resolvedFrom ? targetId : undefined;

    if (existing) {
      if (
        existing.to_id !== targetId ||
        existing.text !== body.text ||
        existing.kind !== kind ||
        existing.reply_to_id !== replyTo
      ) {
        throw new HttpError(409, "client_message_id already used for a different message");
      }
    }
    if (replyTo !== null) {
      const original = stmts.selectMessageById.get(replyTo) as { from_id: string; to_id: string; kind: string } | null;
      if (!original || original.kind !== "request" || original.to_id !== body.from_id || original.from_id !== targetId) {
        throw new HttpError(400, "reply must reverse the participants of an existing request");
      }
    }

    touchPeer(body.from_id);
    const sender = stmts.selectSenderSnapshot.get(body.from_id) as {
      nickname: string;
      machine: string;
      cwd: string;
      summary: string;
    } | null;
    const after = db
      .query("SELECT id, last_seen, runtime, cwd, machine FROM peers WHERE id = ?")
      .get(targetId) as { id: string; last_seen: string; runtime: string | null; cwd: string; machine: string } | null;

    const duplicate = Boolean(existing);
    const message_id = existing
      ? existing.id
      : Number(
          stmts.insertMessage.run(
            body.from_id,
            targetId,
            body.text,
            new Date().toISOString(),
            kind,
            replyTo,
            clientId,
            sender?.nickname ?? null,
            sender?.machine ?? null,
            sender?.cwd ?? null,
            sender?.summary ?? null,
            null,
          ).lastInsertRowid,
        );
    const known = PEER_ID_RE.test(targetId);
    const live = Boolean(after && !peerIsStale(after) && after.runtime !== "poll");
    const wakeUrl = config.leadWakeUrl();
    // Store replies and notifications for pickup. Only requests can start a T3 turn.
    const wakeOutcome = kind !== "request" ? undefined : !known ? "no-route" : live ? undefined : wakeUrl ? undefined : "unconfigured";

    return {
      ok: true,
      message_id,
      duplicate,
      kind,
      replyTo,
      wake: wakeOutcome,
      forward: kind === "request" && known && !live && Boolean(wakeUrl),
      wakeUrl,
      targetId,
      resolvedFrom,
      resolvedToId,
      cwd: after?.cwd ?? before?.cwd ?? null,
      machine: after?.machine ?? before?.machine ?? null,
    };
  });

  async function handleSendMessage(body: SendMessageRequest) {
    const stored = sendMessage(body);
    if (!stored.duplicate) {
      counters.sent += 1;
      waiters.notifyMessage(stored.targetId);
      if (stored.replyTo !== null) waiters.notifyReply(stored.replyTo);
      emit("message.sent", {
        id: stored.message_id,
        from_id: body.from_id,
        to_id: stored.targetId,
        kind: stored.kind,
        reply_to_id: stored.replyTo,
        preview: compactPreview(body.text),
      });
    }
    const baseResponse = {
      ok: true,
      message_id: stored.message_id,
      duplicate: stored.duplicate,
      to_id: stored.targetId,
      ...(stored.resolvedFrom ? { resolved_from: stored.resolvedFrom } : {}),
      ...(stored.resolvedToId ? { resolved_to_id: stored.resolvedToId } : {}),
    };
    if (!stored.forward) {
      if (!stored.duplicate && stored.wake) wake.recordOutcome(stored.wake);
      return { ...baseResponse, ...(stored.wake ? { wake: stored.wake } : {}) };
    }
    const wakeResult = await wake.forwardWake(stored.wakeUrl, {
      to_id: stored.targetId,
      from_id: body.from_id,
      kind: stored.kind,
      message_id: stored.message_id,
      cwd: stored.cwd,
      machine: stored.machine,
    });
    return { ...baseResponse, wake: wakeResult };
  }

  function handlePollMessages(body: PollMessagesRequest): PollMessagesResponse {
    if (getPeerLease(body.id)) throw new HttpError(409, "leased peers must use claim-messages");
    touchPeer(body.id);
    const messages = stmts.selectUndelivered.all(body.id) as Message[];
    for (const msg of messages) stmts.markDelivered.run(msg.id);
    counters.claimed += messages.length;
    counters.acked += messages.length;
    return { messages };
  }

  const claimMessages = db.transaction(
    (id: string, leaseId: string, now: string, claimExpiresAt: string): Message[] => {
      if (config.maxDeliveryAttempts > 0) {
        stmts.deadLetterExhausted.run(id, now, config.maxDeliveryAttempts);
      }
      const candidates = stmts.selectClaimableMessages.all(id, now) as Message[];
      const claimed: Message[] = [];
      const fingerprint = leaseFingerprint(leaseId);
      for (const message of candidates) {
        if (stmts.claimMessage.run(claimExpiresAt, fingerprint, message.id, now).changes === 1) {
          claimed.push(message);
        }
      }
      return claimed;
    },
  );

  async function handleClaimMessages(body: ClaimMessagesRequest): Promise<ClaimMessagesResponse> {
    const lease = requireLeaseOwner(body.id, body);
    if (!lease) throw new HttpError(409, "claim-messages requires a leased peer");

    const claimOnce = (activeLease: PeerLease) => {
      const now = new Date();
      return claimMessages(
        body.id,
        activeLease.lease_id,
        now.toISOString(),
        new Date(now.getTime() + config.visibilityTimeoutMs).toISOString(),
      );
    };

    let messages = claimOnce(lease);
    if (messages.length === 0 && typeof body.wait_ms === "number" && Number.isFinite(body.wait_ms) && body.wait_ms > 0) {
      await waiters.waitForMessage(body.id, Math.min(25_000, Math.floor(body.wait_ms)));
      const currentLease = requireLeaseOwner(body.id, body);
      if (!currentLease) throw new HttpError(409, "claim-messages requires a leased peer");
      messages = claimOnce(currentLease);
    }

    counters.claimed += messages.length;
    touchPeer(body.id);
    return { messages };
  }

  function handleAckMessages(body: AckMessagesRequest): AckMessagesResponse {
    const lease = requireLeaseOwner(body.id, body);
    if (!lease) throw new HttpError(409, "ack-messages requires a leased peer");
    if (!Array.isArray(body.message_ids)) throw new HttpError(400, "ack-messages requires message_ids");

    const messageIds = normalizePositiveIds(body.message_ids, config.claimBatchSize);
    const ackedIds: number[] = [];
    const ackTransaction = db.transaction(() => {
      const fingerprint = leaseFingerprint(lease.lease_id);
      for (const messageId of messageIds) {
        if (stmts.ackClaimedMessage.run(messageId, body.id, fingerprint).changes > 0) ackedIds.push(messageId);
      }
    });
    ackTransaction();
    counters.acked += ackedIds.length;
    touchPeer(body.id);
    if (ackedIds.length > 0) emit("message.acked", { id: body.id, acked_ids: ackedIds });
    return { ok: true, acked: ackedIds.length, acked_ids: ackedIds };
  }

  function handleMessageStatus(body: MessageStatusRequest): MessageStatusResponse {
    const id = parsePositiveId(body?.id, "message-status requires a positive integer id");
    const row = db
      .query(
        `SELECT id, from_id, to_id, kind, reply_to_id, sent_at, delivered, claim_expires_at, delivery_attempts, dead_lettered
         FROM messages WHERE id = ?`,
      )
      .get(id) as {
      id: number;
      from_id: string;
      to_id: string;
      kind: MessageKind;
      reply_to_id: number | null;
      sent_at: string;
      delivered: number;
      claim_expires_at: string | null;
      delivery_attempts: number;
      dead_lettered: number;
    } | null;

    if (!row) return { found: false };
    return {
      found: true,
      id: row.id,
      from_id: row.from_id,
      to_id: row.to_id,
      kind: row.kind,
      reply_to_id: row.reply_to_id,
      sent_at: row.sent_at,
      state: messageState(row),
      delivery_attempts: row.delivery_attempts,
      replies: stmts.selectRepliesByParent.all(id) as Message[],
    };
  }

  function handleThread(body: { message_id?: unknown; id?: unknown }): ThreadResponse {
    const id = parsePositiveId(body?.message_id ?? body?.id, "thread requires a positive message_id");

    let currentId = id;
    const visited = new Set<number>([currentId]);
    for (let hop = 0; hop < 32; hop++) {
      const row = db
        .query("SELECT id, reply_to_id FROM messages WHERE id = ?")
        .get(currentId) as { id: number; reply_to_id: number | null } | null;
      if (!row) {
        if (hop === 0) return { found: false };
        break;
      }
      if (row.reply_to_id === null || visited.has(row.reply_to_id)) break;
      const parentExists = db.query("SELECT id FROM messages WHERE id = ?").get(row.reply_to_id) as { id: number } | null;
      if (!parentExists) break;
      visited.add(row.reply_to_id);
      currentId = row.reply_to_id;
    }

    const root = stmts.selectMessageFullById.get(currentId) as Message | null;
    if (!root) return { found: false };

    const seenIds = new Set<number>([root.id]);
    const collected: Message[] = [root];
    const queue: number[] = [root.id];

    while (queue.length > 0 && collected.length < 500) {
      const parentId = queue.shift()!;
      for (const child of stmts.selectRepliesByParent.all(parentId) as Message[]) {
        if (seenIds.has(child.id)) continue;
        seenIds.add(child.id);
        collected.push(child);
        queue.push(child.id);
        if (collected.length >= 500) break;
      }
    }

    collected.sort((a, b) => a.id - b.id);
    return { found: true, root_id: root.id, root, messages: collected };
  }

  async function handleWaitForReply(body: {
    message_id?: unknown;
    id?: unknown;
    wait_ms?: unknown;
  }): Promise<WaitForReplyResponse> {
    const messageId = parsePositiveId(body?.message_id ?? body?.id, "wait-for-reply requires a positive message_id");
    const fetchRow = () =>
      db
        .query("SELECT id, delivered, claim_expires_at, dead_lettered FROM messages WHERE id = ?")
        .get(messageId) as { id: number; delivered: number; claim_expires_at: string | null; dead_lettered: number } | null;

    let row = fetchRow();
    if (!row) return { found: false, replied: false, replies: [] };

    let replies = stmts.selectRepliesByParent.all(messageId) as Message[];
    if (replies.length === 0 && typeof body?.wait_ms === "number" && Number.isFinite(body.wait_ms) && body.wait_ms > 0) {
      await waiters.waitForReply(messageId, Math.min(25_000, Math.floor(body.wait_ms)));
      row = fetchRow();
      if (!row) return { found: false, replied: false, replies: [] };
      replies = stmts.selectRepliesByParent.all(messageId) as Message[];
    }

    return {
      found: true,
      message_id: messageId,
      replied: replies.length > 0,
      replies,
      status: messageState(row),
    };
  }

  const broadcastTx = db.transaction((body: BroadcastRequest): BroadcastResponse => {
    if (
      !body ||
      typeof body.from_id !== "string" ||
      !body.from_id.trim() ||
      typeof body.text !== "string" ||
      !body.text.trim() ||
      Buffer.byteLength(body.text) > 65536
    ) {
      throw new HttpError(400, "broadcast requires sender and nonempty text up to 64 KiB");
    }
    if (!["fleet", "machine", "directory", "repo"].includes(body.scope)) {
      throw new HttpError(400, "broadcast requires scope: fleet|machine|directory|repo");
    }
    const kind = body.kind ?? "notification";
    if (kind !== "notification" && kind !== "request") {
      throw new HttpError(400, "broadcast kind must be notification or request");
    }
    requireLeaseOwner(body.from_id, body);

    let targets = handleListPeers({
      scope: body.scope,
      cwd: body.cwd ?? "/",
      git_root: body.git_root ?? null,
      machine: body.machine,
      exclude_id: body.from_id,
      active_only: body.active_only ?? true,
    });
    if (typeof body.runtime === "string" && body.runtime.trim()) {
      const targetRuntime = body.runtime.trim();
      targets = targets.filter((p) => p.runtime === targetRuntime);
    }

    touchPeer(body.from_id);
    const sender = stmts.selectSenderSnapshot.get(body.from_id) as {
      nickname: string;
      machine: string;
      cwd: string;
      summary: string;
    } | null;

    const nowIso = new Date().toISOString();
    const recipients: Array<{ to_id: string; message_id: number }> = [];
    for (const peer of targets) {
      const message_id = Number(
        stmts.insertMessage.run(
          body.from_id,
          peer.id,
          body.text,
          nowIso,
          kind,
          null,
          null,
          sender?.nickname ?? null,
          sender?.machine ?? null,
          sender?.cwd ?? null,
          sender?.summary ?? null,
          null,
        ).lastInsertRowid,
      );
      recipients.push({ to_id: peer.id, message_id });
    }

    return { ok: true, sent_count: recipients.length, recipients };
  });

  function handleBroadcast(body: BroadcastRequest): BroadcastResponse {
    const result = broadcastTx(body);
    counters.sent += result.sent_count;
    counters.broadcast += result.sent_count;
    for (const r of result.recipients) waiters.notifyMessage(r.to_id);
    if (result.sent_count > 0) {
      emit("message.broadcast", {
        from_id: body.from_id,
        scope: body.scope,
        sent_count: result.sent_count,
        recipients: result.recipients.map((r) => r.to_id),
        preview: compactPreview(body.text),
      });
    }
    return result;
  }

  function handleDeadLetters(body: DeadLettersRequest, isAdmin: boolean): DeadLettersResponse {
    if (hasAdminTokens() && !isAdmin) throw new HttpError(403, "admin token required");
    const action = body?.action ?? "list";

    if (action === "list") {
      const limit = Math.max(1, Math.min(100, Number(body?.limit ?? 50) || 50));
      const toId = typeof body?.to_id === "string" && body.to_id.trim() ? body.to_id.trim() : null;
      const messages = toId
        ? (stmts.selectDeadLettersByTo.all(toId, limit) as Message[])
        : (stmts.selectDeadLetters.all(limit) as Message[]);
      return { ok: true, messages };
    }

    if (!Array.isArray(body?.message_ids)) throw new HttpError(400, "dead-letters action requires message_ids");
    const ids = normalizePositiveIds(body.message_ids, 100);

    if (action === "replay") {
      const replayedIds: number[] = [];
      const notifyTargets = new Set<string>();
      const tx = db.transaction(() => {
        const selectDl = db.prepare("SELECT id, to_id FROM messages WHERE id = ? AND dead_lettered = 1");
        const resetDl = db.prepare(
          `UPDATE messages
           SET dead_lettered = 0, delivery_attempts = 0, claim_expires_at = NULL, claimed_by_lease_fingerprint = NULL
           WHERE id = ? AND dead_lettered = 1`,
        );
        for (const id of ids) {
          const row = selectDl.get(id) as { id: number; to_id: string } | null;
          if (row && resetDl.run(id).changes > 0) {
            replayedIds.push(id);
            notifyTargets.add(row.to_id);
          }
        }
      });
      tx();
      for (const peerId of notifyTargets) waiters.notifyMessage(peerId);
      if (replayedIds.length > 0) emit("message.replayed", { replayed_ids: replayedIds });
      return { ok: true, replayed: replayedIds.length, replayed_ids: replayedIds };
    }

    if (action === "discard") {
      let discarded = 0;
      const tx = db.transaction(() => {
        const delDl = db.prepare("DELETE FROM messages WHERE id = ? AND dead_lettered = 1");
        for (const id of ids) discarded += delDl.run(id).changes;
      });
      tx();
      return { ok: true, discarded };
    }

    throw new HttpError(400, "invalid dead-letters action");
  }

  function handleRecentMessages(body: { limit?: unknown; peer_id?: unknown; unread_only?: unknown }): RecentMessagesResponse {
    const limit = Math.max(1, Math.min(100, Number(body?.limit ?? 30) || 30));
    const peerId = typeof body?.peer_id === "string" && body.peer_id.trim() ? body.peer_id.trim() : null;
    const unreadOnly = body?.unread_only === true;

    const clauses: string[] = [];
    const params: Array<string | number> = [];
    if (peerId) {
      clauses.push("(from_id = ? OR to_id = ?)");
      params.push(peerId, peerId);
    }
    if (unreadOnly) clauses.push("delivered = 0 AND dead_lettered = 0");
    const where = clauses.length ? `WHERE ${clauses.join(" AND ")}` : "";
    const rows = db
      .query(
        `SELECT id, from_id, to_id, from_nickname, from_machine, kind, reply_to_id, sent_at, delivered, dead_lettered, delivery_attempts, text, channel
         FROM messages ${where} ORDER BY id DESC LIMIT ?`,
      )
      .all(...params, limit) as Array<{
      id: number;
      from_id: string;
      to_id: string;
      from_nickname: string | null;
      from_machine: string | null;
      kind: MessageKind;
      reply_to_id: number | null;
      sent_at: string;
      delivered: number;
      dead_lettered: number;
      delivery_attempts: number;
      text: string;
      channel: string | null;
    }>;

    const messages: RecentMessageSummary[] = rows.map((r) => ({
      id: r.id,
      from_id: r.from_id,
      to_id: r.to_id,
      from_nickname: r.from_nickname,
      from_machine: r.from_machine,
      kind: r.kind,
      reply_to_id: r.reply_to_id,
      sent_at: r.sent_at,
      delivered: Boolean(r.delivered),
      dead_lettered: Boolean(r.dead_lettered),
      delivery_attempts: r.delivery_attempts,
      text_preview: compactPreview(r.text),
      ...(r.channel ? { channel: r.channel } : {}),
    }));

    return { ok: true, messages };
  }

  // --- v0.5.0: Topic Pub/Sub Channels ---

  function handleChannelSubscribe(body: ChannelSubscribeRequest & { peer_id?: string }, isAdmin = false): ChannelSubscribeResponse {
    const peerId = typeof body?.id === "string" && body.id.trim() ? body.id.trim() : typeof body?.peer_id === "string" ? body.peer_id.trim() : "";
    if (!peerId) {
      throw new HttpError(400, "channel-subscribe requires peer id");
    }
    const channel = normalizeChannel(body.channel);
    requireLeaseOwner(peerId, body, isAdmin);
    const peer = db.query("SELECT id FROM peers WHERE id = ?").get(peerId) as { id: string } | null;
    if (!peer) throw new HttpError(404, `peer not found: ${peerId}`);
    stmts.subscribeChannel.run(channel, peerId, new Date().toISOString());
    touchPeer(peerId);
    emit("channel.subscribed", { id: peerId, channel });
    return { ok: true, channel, subscribed: true };
  }

  function handleChannelUnsubscribe(body: ChannelSubscribeRequest & { peer_id?: string }, isAdmin = false): ChannelSubscribeResponse {
    const peerId = typeof body?.id === "string" && body.id.trim() ? body.id.trim() : typeof body?.peer_id === "string" ? body.peer_id.trim() : "";
    if (!peerId) {
      throw new HttpError(400, "channel-unsubscribe requires peer id");
    }
    const channel = normalizeChannel(body.channel);
    requireLeaseOwner(peerId, body, isAdmin);
    stmts.unsubscribeChannel.run(channel, peerId);
    touchPeer(peerId);
    emit("channel.unsubscribed", { id: peerId, channel });
    return { ok: true, channel, subscribed: false };
  }

  const channelPublishTx = db.transaction((body: ChannelPublishRequest): ChannelPublishResponse => {
    if (
      !body ||
      typeof body.from_id !== "string" ||
      !body.from_id.trim() ||
      typeof body.text !== "string" ||
      !body.text.trim() ||
      Buffer.byteLength(body.text) > 65536
    ) {
      throw new HttpError(400, "channel-publish requires sender, channel, and nonempty text up to 64 KiB");
    }
    const channel = normalizeChannel(body.channel);
    const kind = body.kind ?? "notification";
    if (kind !== "notification" && kind !== "request") {
      throw new HttpError(400, "channel-publish kind must be notification or request");
    }
    requireLeaseOwner(body.from_id, body);
    cleanStalePeers();

    const rows = stmts.selectChannelSubscribers.all(channel) as Array<{ peer_id: string }>;
    const excludeSender = body.exclude_sender !== false;
    const targets = rows.map((r) => r.peer_id).filter((pid) => !excludeSender || pid !== body.from_id);

    touchPeer(body.from_id);
    const sender = stmts.selectSenderSnapshot.get(body.from_id) as {
      nickname: string;
      machine: string;
      cwd: string;
      summary: string;
    } | null;

    const nowIso = new Date().toISOString();
    const taggedText = `[#${channel}] ${body.text}`;
    const recipients: Array<{ to_id: string; message_id: number }> = [];
    for (const peerId of targets) {
      const message_id = Number(
        stmts.insertMessage.run(
          body.from_id,
          peerId,
          taggedText,
          nowIso,
          kind,
          null,
          null,
          sender?.nickname ?? null,
          sender?.machine ?? null,
          sender?.cwd ?? null,
          sender?.summary ?? null,
          channel,
        ).lastInsertRowid,
      );
      recipients.push({ to_id: peerId, message_id });
    }
    return { ok: true, channel, sent_count: recipients.length, recipients };
  });

  function handleChannelPublish(body: ChannelPublishRequest): ChannelPublishResponse {
    const result = channelPublishTx(body);
    counters.sent += result.sent_count;
    counters.published += result.sent_count;
    for (const r of result.recipients) waiters.notifyMessage(r.to_id);
    emit("channel.published", {
      channel: result.channel,
      from_id: body.from_id,
      sent_count: result.sent_count,
      recipients: result.recipients.map((r) => r.to_id),
      preview: compactPreview(body.text),
    });
    return result;
  }

  function handleListChannels(body: { peer_id?: unknown }): ChannelsResponse {
    cleanStalePeers();
    const filterPeer = typeof body?.peer_id === "string" && body.peer_id.trim() ? body.peer_id.trim() : null;
    const subRows = db
      .query("SELECT channel, peer_id FROM channel_subscriptions ORDER BY channel ASC, subscribed_at ASC")
      .all() as Array<{ channel: string; peer_id: string }>;

    const byChannel = new Map<string, string[]>();
    for (const row of subRows) {
      let arr = byChannel.get(row.channel);
      if (!arr) {
        arr = [];
        byChannel.set(row.channel, arr);
      }
      arr.push(row.peer_id);
    }

    const msgStats = db
      .query(
        "SELECT channel, COUNT(*) AS cnt, MAX(sent_at) AS last_at FROM messages WHERE channel IS NOT NULL GROUP BY channel",
      )
      .all() as Array<{ channel: string; cnt: number; last_at: string | null }>;
    const statsByChannel = new Map(msgStats.map((r) => [r.channel, r]));

    const channelNames = new Set<string>([...byChannel.keys(), ...statsByChannel.keys()]);
    const channels: ChannelSummary[] = [];
    for (const name of [...channelNames].sort()) {
      const subscribers = byChannel.get(name) ?? [];
      if (filterPeer && !subscribers.includes(filterPeer)) continue;
      const stat = statsByChannel.get(name);
      channels.push({
        channel: name,
        subscribers,
        subscriber_count: subscribers.length,
        message_count: stat?.cnt ?? 0,
        last_message_at: stat?.last_at ?? null,
      });
    }
    return { ok: true, channels };
  }

  // --- v0.5.0: Fleet Blackboard (KV + Atomic CAS & TTL Locks) ---

  const kvSetTx = db.transaction((body: KvSetRequest, isAdmin: boolean): KvSetResponse => {
    const key = normalizeKvKey(body?.key);
    if (typeof body?.value !== "string" || Buffer.byteLength(body.value) > 65536) {
      throw new HttpError(400, "kv-set requires string value up to 64 KiB");
    }
    const ownerId = typeof body.owner_id === "string" && body.owner_id.trim() ? body.owner_id.trim() : null;
    if (ownerId) requireLeaseOwner(ownerId, body, isAdmin);

    const nowMs = Date.now();
    const nowIso = new Date(nowMs).toISOString();
    stmts.purgeExpiredKv.run(nowIso);

    const existing = stmts.selectKv.get(key) as KvEntry | null;
    if (body.if_absent && existing) {
      throw new HttpError(409, `key "${key}" is already held by ${existing.owner_id ?? "unknown"} (v${existing.version})`, {
        conflict: "exists",
        current: existing,
      });
    }
    if (body.expected_version !== undefined && body.expected_version !== null) {
      const expected = Number(body.expected_version);
      const currentVer = existing?.version ?? 0;
      if (!Number.isInteger(expected) || expected !== currentVer) {
        throw new HttpError(409, `version conflict on "${key}": expected ${expected}, current ${currentVer}`, {
          conflict: "version_mismatch",
          current: existing,
        });
      }
    }

    let expiresAt: string | null = null;
    if (body.ttl_ms !== undefined && body.ttl_ms !== null) {
      const ttl = Number(body.ttl_ms);
      if (!Number.isFinite(ttl) || ttl < 100) {
        throw new HttpError(400, "ttl_ms must be >= 100");
      }
      const clamped = Math.min(30 * 24 * 60 * 60 * 1000, Math.floor(ttl));
      expiresAt = new Date(nowMs + clamped).toISOString();
    }

    const nextVersion = existing ? existing.version + 1 : 1;
    stmts.upsertKv.run(key, body.value, ownerId, nextVersion, expiresAt, nowIso);
    if (ownerId) touchPeer(ownerId);

    return {
      ok: true,
      entry: {
        key,
        value: body.value,
        owner_id: ownerId,
        version: nextVersion,
        expires_at: expiresAt,
        updated_at: nowIso,
      },
    };
  });

  function handleKvSet(body: KvSetRequest, isAdmin = false): KvSetResponse {
    const res = kvSetTx(body, isAdmin);
    emit("kv.set", {
      key: res.entry.key,
      owner_id: res.entry.owner_id,
      version: res.entry.version,
      expires_at: res.entry.expires_at,
    });
    return res;
  }

  function handleKvGet(body: { key?: unknown }): KvGetResponse {
    const key = normalizeKvKey(body?.key);
    stmts.purgeExpiredKv.run(new Date().toISOString());
    const entry = stmts.selectKv.get(key) as KvEntry | null;
    return entry ? { found: true, entry } : { found: false };
  }

  function handleKvList(body: { prefix?: unknown; limit?: unknown }): KvListResponse {
    stmts.purgeExpiredKv.run(new Date().toISOString());
    const limit = Math.max(1, Math.min(200, Number(body?.limit ?? 100) || 100));
    const prefix = typeof body?.prefix === "string" && body.prefix.trim() ? body.prefix.trim() : null;
    const entries = prefix
      ? (stmts.selectKvByPrefix.all(`${prefix.replace(/[\\%_]/g, "\\$&")}%`, limit) as KvEntry[])
      : (stmts.selectKvAll.all(limit) as KvEntry[]);
    return { ok: true, entries };
  }

  const kvDeleteTx = db.transaction((body: KvDeleteRequest, isAdmin: boolean): KvDeleteResponse => {
    const key = normalizeKvKey(body?.key);
    const ownerId = typeof body?.owner_id === "string" && body.owner_id.trim() ? body.owner_id.trim() : null;
    if (ownerId) requireLeaseOwner(ownerId, body, isAdmin);

    stmts.purgeExpiredKv.run(new Date().toISOString());
    const existing = stmts.selectKv.get(key) as KvEntry | null;
    if (!existing) return { ok: true, deleted: false };

    if (!isAdmin && existing.owner_id && existing.owner_id !== ownerId) {
      throw new HttpError(403, `key "${key}" is owned by ${existing.owner_id}`);
    }
    if (body?.expected_version !== undefined && body.expected_version !== null) {
      const expected = Number(body.expected_version);
      if (!Number.isInteger(expected) || expected !== existing.version) {
        throw new HttpError(409, `version conflict on "${key}": expected ${expected}, current ${existing.version}`, {
          conflict: "version_mismatch",
          current: existing,
        });
      }
    }
    stmts.deleteKv.run(key);
    return { ok: true, deleted: true };
  });

  function handleKvDelete(body: KvDeleteRequest, isAdmin = false): KvDeleteResponse {
    const res = kvDeleteTx(body, isAdmin);
    if (res.deleted) emit("kv.deleted", { key: normalizeKvKey(body?.key), owner_id: body?.owner_id ?? null });
    return res;
  }

  const unregisterTx = db.transaction((body: UnregisterRequest, isAdmin = false): void => {
    requireLeaseOwner(body.id, body, isAdmin);
    stmts.deletePeerSubscriptions.run(body.id);
    stmts.deletePeerLease.run(body.id);
    stmts.deletePeer.run(body.id);
  });

  function handleUnregister(body: UnregisterRequest, isAdmin = false): void {
    unregisterTx(body, isAdmin);
    emit("peer.unregistered", { id: body.id });
  }

  return {
    handleRegister,
    handleHeartbeat,
    handleSetState,
    handleSetSummary,
    handleSetNickname,
    handleSetContext,
    handleListPeers,
    handleSendMessage,
    handlePollMessages,
    handleClaimMessages,
    handleAckMessages,
    handleMessageStatus,
    handleThread,
    handleWaitForReply,
    handleBroadcast,
    handleDeadLetters,
    handleRecentMessages,
    handleChannelSubscribe,
    handleChannelUnsubscribe,
    handleChannelPublish,
    handleListChannels,
    handleKvSet,
    handleKvGet,
    handleKvList,
    handleKvDelete,
    handleUnregister,
    getCounters: () => ({ ...counters }),
  };
}

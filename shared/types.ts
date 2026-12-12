// Unique ID for each Claude Code instance (generated on registration)
export type PeerId = string;

export interface Peer {
  id: PeerId;
  nickname: string;
  context_window: number | null;
  context_used: number | null;
  context_note: string;
  tier: "production" | "staging" | "infrastructure";
  payload_version: number;
  pid: number;
  cwd: string;
  git_root: string | null;
  tty: string | null;
  machine: string;
  summary: string;
  registered_at: string; // ISO timestamp
  last_seen: string; // ISO timestamp
  parent_id: string | null;
  runtime: string | null;
  rings: number[] | null;
  blocked_on: string | null;
  blocked_since: string | null;
}

export interface Message {
  id: number;
  from_id: PeerId;
  to_id: PeerId;
  text: string;
  sent_at: string; // ISO timestamp
  delivered: boolean;
  kind: MessageKind;
  reply_to_id: number | null;
  from_nickname?: string | null;
  from_machine?: string | null;
  from_cwd?: string | null;
  from_summary?: string | null;
  delivery_attempts?: number;
  dead_lettered?: boolean;
  channel?: string | null;
}

export type MessageKind = "request" | "reply" | "notification";

// --- Broker API types ---

export interface RegisterRequest {
  requested_id: string;
  instance_id?: string;
  lease_id?: string;
  nickname?: string;
  context_window?: number | null;
  context_used?: number | null;
  context_note?: string;
  tier?: "production" | "staging" | "infrastructure";
  payload_version?: number;
  pid: number;
  cwd: string;
  git_root: string | null;
  tty: string | null;
  machine: string;
  summary: string;
  parent_id?: string | null;
  runtime?: string | null;
  rings?: number[] | string | null;
}

export interface RegisterResponse {
  id: PeerId;
  role?: "owner" | "standby";
  lease_id?: string | null;
  lease_expires_at?: string;
}

export interface LeaseCredentials {
  instance_id?: string;
  lease_id?: string;
}

export interface HeartbeatRequest extends LeaseCredentials {
  id: PeerId;
  context_window?: number | null;
  context_used?: number | null;
}

export interface SetSummaryRequest extends LeaseCredentials {
  id: PeerId;
  summary: string;
}

export interface SetNicknameRequest extends LeaseCredentials {
  id: PeerId;
  nickname: string;
}

export interface SetContextRequest extends LeaseCredentials {
  id: PeerId;
  context_window?: number | null;
  context_used?: number | null;
  context_note?: string;
}

export interface SetStateRequest extends LeaseCredentials {
  id: PeerId;
  blocked_on?: string | null;
  blocked_since?: string | null;
}

export interface ListPeersRequest {
  scope: "machine" | "directory" | "repo" | "fleet";
  // The requesting peer's context (used for filtering)
  cwd: string;
  git_root: string | null;
  machine?: string;
  exclude_id?: PeerId;
  /**
   * When true, hide default zombie noise:
   * - no TTY (headless) AND summary matches idle/awaiting boilerplate
   * Orchestrators should default this on for tasking.
   */
  active_only?: boolean;
}

export interface SendMessageRequest extends LeaseCredentials {
  from_id: PeerId;
  to_id: PeerId;
  text: string;
  kind?: MessageKind;
  reply_to_id?: number;
  client_message_id?: string;
}

export interface SendMessageResponse {
  ok: boolean;
  message_id?: number;
  duplicate?: boolean;
  error?: string;
  wake?: "sent" | "failed" | "no-route" | "unconfigured";
  to_id?: PeerId;
  resolved_from?: string;
  resolved_to_id?: PeerId;
}

export interface PollMessagesRequest {
  id: PeerId;
}

export interface PollMessagesResponse {
  messages: Message[];
}

export interface ClaimMessagesRequest extends LeaseCredentials {
  id: PeerId;
  wait_ms?: number;
}

export interface ClaimMessagesResponse {
  messages: Message[];
}

export interface AckMessagesRequest extends LeaseCredentials {
  id: PeerId;
  message_ids: number[];
}

export interface AckMessagesResponse {
  ok: boolean;
  acked: number;
  acked_ids?: number[];
}

export interface MessageStatusRequest {
  id: number;
}

export interface MessageStatusResponse {
  found: boolean;
  id?: number;
  from_id?: PeerId;
  to_id?: PeerId;
  kind?: MessageKind;
  reply_to_id?: number | null;
  sent_at?: string;
  state?: "queued" | "claimed" | "delivered" | "dead_lettered";
  delivery_attempts?: number;
  replies?: Message[];
}

export interface UnregisterRequest extends LeaseCredentials {
  id: PeerId;
}

export interface BroadcastRequest extends LeaseCredentials {
  from_id: PeerId;
  scope: "machine" | "directory" | "repo" | "fleet";
  text: string;
  kind?: "notification" | "request";
  active_only?: boolean;
  runtime?: string;
  cwd?: string;
  git_root?: string | null;
  machine?: string;
}

export interface BroadcastResponse {
  ok: boolean;
  sent_count: number;
  recipients: Array<{ to_id: PeerId; message_id: number }>;
}

export interface ThreadResponse {
  found: boolean;
  root_id?: number;
  root?: Message;
  messages?: Message[];
}

export interface WaitForReplyResponse {
  found: boolean;
  message_id?: number;
  replied: boolean;
  replies: Message[];
  status?: "queued" | "claimed" | "delivered" | "dead_lettered";
}

export interface DeadLettersRequest {
  action?: "list" | "replay" | "discard";
  to_id?: PeerId;
  message_ids?: number[];
  limit?: number;
}

export interface DeadLettersResponse {
  ok: boolean;
  messages?: Message[];
  replayed?: number;
  replayed_ids?: number[];
  discarded?: number;
}

export interface RecentMessageSummary {
  id: number;
  from_id: PeerId;
  to_id: PeerId;
  from_nickname: string | null;
  from_machine: string | null;
  kind: MessageKind;
  reply_to_id: number | null;
  sent_at: string;
  delivered: boolean;
  dead_lettered: boolean;
  delivery_attempts: number;
  text_preview: string;
  channel?: string | null;
}

export interface RecentMessagesResponse {
  ok: boolean;
  supported?: boolean;
  messages: RecentMessageSummary[];
}

export interface BrokerMetrics {
  version: string;
  uptime_s: number;
  peers: number;
  active_leases: number;
  unread_messages: number;
  dead_letter_messages: number;
  total_messages: number;
  channels?: number;
  kv_keys?: number;
  sse_subscribers?: number;
  db_size_bytes: number;
  counters: {
    sent: number;
    broadcast: number;
    published?: number;
    claimed: number;
    acked: number;
  };
  wake_stats: {
    sent: number;
    failed: number;
    no_route: number;
    unconfigured: number;
  };
  waiters: {
    message_waiters: number;
    reply_waiters: number;
  };
}

// --- v0.5.0: Real-time SSE events, Topic Channels, and Fleet Blackboard ---

export type FleetEventType =
  | "peer.registered"
  | "peer.unregistered"
  | "peer.state"
  | "peer.updated"
  | "message.sent"
  | "message.broadcast"
  | "message.acked"
  | "message.replayed"
  | "channel.subscribed"
  | "channel.unsubscribed"
  | "channel.published"
  | "kv.set"
  | "kv.deleted";

export interface FleetEvent {
  seq: number;
  type: FleetEventType;
  ts: string;
  data: Record<string, unknown>;
}

export interface ChannelSubscribeRequest extends LeaseCredentials {
  id: PeerId;
  channel: string;
}

export interface ChannelSubscribeResponse {
  ok: boolean;
  channel: string;
  subscribed: boolean;
}

export interface ChannelPublishRequest extends LeaseCredentials {
  from_id: PeerId;
  channel: string;
  text: string;
  kind?: "notification" | "request";
  exclude_sender?: boolean;
}

export interface ChannelPublishResponse {
  ok: boolean;
  channel: string;
  sent_count: number;
  recipients: Array<{ to_id: PeerId; message_id: number }>;
}

export interface ChannelSummary {
  channel: string;
  subscribers: PeerId[];
  subscriber_count: number;
  message_count: number;
  last_message_at: string | null;
}

export interface ChannelsResponse {
  ok: boolean;
  supported?: boolean;
  channels: ChannelSummary[];
}

export interface KvEntry {
  key: string;
  value: string;
  owner_id: string | null;
  version: number;
  expires_at: string | null;
  updated_at: string;
}

export interface KvSetRequest extends LeaseCredentials {
  key: string;
  value: string;
  owner_id?: PeerId | null;
  ttl_ms?: number | null;
  expected_version?: number | null;
  if_absent?: boolean;
}

export interface KvSetResponse {
  ok: boolean;
  entry: KvEntry;
}

export interface KvGetResponse {
  found: boolean;
  entry?: KvEntry;
}

export interface KvListResponse {
  ok: boolean;
  supported?: boolean;
  entries: KvEntry[];
}

export interface KvDeleteRequest extends LeaseCredentials {
  key: string;
  owner_id?: PeerId | null;
  expected_version?: number | null;
}

export interface KvDeleteResponse {
  ok: boolean;
  deleted: boolean;
}

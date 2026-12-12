import { Database } from "bun:sqlite";
import { statSync } from "node:fs";
import { pidAlive } from "../shared/core.ts";
import type { Peer } from "../shared/types.ts";

export interface BrokerDbConfig {
  dbPath: string;
  stalePeerMs: number;
  deliveredRetentionDays: number;
  claimBatchSize: number;
  localHostname: string;
}

export const MESSAGE_COLUMNS =
  "id, from_id, to_id, text, sent_at, delivered, kind, reply_to_id, from_nickname, from_machine, from_cwd, from_summary, delivery_attempts, channel";

export const PEER_IDENTITY_COLUMNS =
  "nickname, summary, context_window, context_used, context_note, parent_id, runtime, rings, blocked_on, blocked_since";

export function createBrokerDb(config: BrokerDbConfig) {
  const db = new Database(config.dbPath);
  db.run("PRAGMA journal_mode = WAL");
  db.run("PRAGMA busy_timeout = 3000");

  db.run(`
    CREATE TABLE IF NOT EXISTS peers (
      id TEXT PRIMARY KEY,
      pid INTEGER NOT NULL,
      cwd TEXT NOT NULL,
      git_root TEXT,
      tty TEXT,
      machine TEXT NOT NULL DEFAULT 'unknown',
      nickname TEXT NOT NULL DEFAULT '',
      context_window INTEGER,
      context_used INTEGER,
      context_note TEXT NOT NULL DEFAULT '',
      tier TEXT NOT NULL DEFAULT 'production',
      payload_version INTEGER NOT NULL DEFAULT 1,
      instance_id TEXT,
      parent_id TEXT,
      runtime TEXT,
      rings TEXT,
      blocked_on TEXT,
      blocked_since TEXT,
      summary TEXT NOT NULL DEFAULT '',
      registered_at TEXT NOT NULL,
      last_seen TEXT NOT NULL
    )
  `);

  const peerColumns = new Set(
    (db.query("PRAGMA table_info(peers)").all() as { name: string }[]).map((row) => row.name),
  );
  for (const [name, definition] of Object.entries({
    machine: "TEXT NOT NULL DEFAULT 'unknown'",
    nickname: "TEXT NOT NULL DEFAULT ''",
    context_window: "INTEGER",
    context_used: "INTEGER",
    context_note: "TEXT NOT NULL DEFAULT ''",
    tier: "TEXT NOT NULL DEFAULT 'production'",
    payload_version: "INTEGER NOT NULL DEFAULT 1",
    instance_id: "TEXT",
    parent_id: "TEXT",
    runtime: "TEXT",
    rings: "TEXT",
    blocked_on: "TEXT",
    blocked_since: "TEXT",
  })) {
    if (!peerColumns.has(name)) db.run(`ALTER TABLE peers ADD COLUMN ${name} ${definition}`);
  }

  db.run(`
    CREATE TABLE IF NOT EXISTS messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      from_id TEXT NOT NULL,
      to_id TEXT NOT NULL,
      text TEXT NOT NULL,
      sent_at TEXT NOT NULL,
      delivered INTEGER NOT NULL DEFAULT 0,
      claim_expires_at TEXT,
      claimed_by_lease_fingerprint TEXT,
      delivery_attempts INTEGER NOT NULL DEFAULT 0,
      kind TEXT NOT NULL DEFAULT 'request',
      reply_to_id INTEGER,
      client_message_id TEXT,
      from_nickname TEXT,
      from_machine TEXT,
      from_cwd TEXT,
      from_summary TEXT,
      dead_lettered INTEGER NOT NULL DEFAULT 0,
      channel TEXT
    )
  `);

  const messageColumns = new Set(
    (db.query("PRAGMA table_info(messages)").all() as { name: string }[]).map((row) => row.name),
  );
  for (const [name, definition] of Object.entries({
    claim_expires_at: "TEXT",
    claimed_by_lease_fingerprint: "TEXT",
    delivery_attempts: "INTEGER NOT NULL DEFAULT 0",
    kind: "TEXT NOT NULL DEFAULT 'request'",
    reply_to_id: "INTEGER",
    client_message_id: "TEXT",
    from_nickname: "TEXT",
    from_machine: "TEXT",
    from_cwd: "TEXT",
    from_summary: "TEXT",
    dead_lettered: "INTEGER NOT NULL DEFAULT 0",
    channel: "TEXT",
  })) {
    if (!messageColumns.has(name)) db.run(`ALTER TABLE messages ADD COLUMN ${name} ${definition}`);
  }
  db.run(
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_client_id ON messages(from_id, client_message_id) WHERE client_message_id IS NOT NULL",
  );
  db.run("CREATE INDEX IF NOT EXISTS idx_messages_reply_to ON messages(reply_to_id) WHERE reply_to_id IS NOT NULL");
  db.run("CREATE INDEX IF NOT EXISTS idx_messages_channel ON messages(channel) WHERE channel IS NOT NULL");

  db.run(`
    CREATE TABLE IF NOT EXISTS peer_leases (
      peer_id TEXT PRIMARY KEY,
      instance_id TEXT NOT NULL,
      lease_id TEXT NOT NULL UNIQUE,
      expires_at TEXT NOT NULL,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      FOREIGN KEY (peer_id) REFERENCES peers(id) ON DELETE CASCADE
    )
  `);

  db.run(`
    CREATE TABLE IF NOT EXISTS channel_subscriptions (
      channel TEXT NOT NULL,
      peer_id TEXT NOT NULL,
      subscribed_at TEXT NOT NULL,
      PRIMARY KEY (channel, peer_id)
    )
  `);
  db.run("CREATE INDEX IF NOT EXISTS idx_channel_subs_peer ON channel_subscriptions(peer_id)");

  db.run(`
    CREATE TABLE IF NOT EXISTS kv_store (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL,
      owner_id TEXT,
      version INTEGER NOT NULL DEFAULT 1,
      expires_at TEXT,
      updated_at TEXT NOT NULL
    )
  `);
  db.run("CREATE INDEX IF NOT EXISTS idx_kv_expires ON kv_store(expires_at) WHERE expires_at IS NOT NULL");

  // Every id that ever registered or carried mail. A send to such a name is a send
  // to that seat (stored, offered to lead-wake), never resolved as some other
  // peer's nickname, even after the seat's row is swept.
  db.run("CREATE TABLE IF NOT EXISTS peer_ids_seen (id TEXT PRIMARY KEY, first_seen TEXT NOT NULL)");
  db.run("INSERT OR IGNORE INTO peer_ids_seen (id, first_seen) SELECT id, last_seen FROM peers");
  db.run("INSERT OR IGNORE INTO peer_ids_seen (id, first_seen) SELECT from_id, min(sent_at) FROM messages GROUP BY from_id");
  db.run("INSERT OR IGNORE INTO peer_ids_seen (id, first_seen) SELECT to_id, min(sent_at) FROM messages WHERE delivered = 1 GROUP BY to_id");

  db.run(`
    CREATE INDEX IF NOT EXISTS idx_messages_delivery_claim
    ON messages (to_id, delivered, claim_expires_at, sent_at, id)
  `);

  const stmts = {
    insertPeer: db.prepare(`
      INSERT INTO peers (id, nickname, context_window, context_used, context_note, tier, payload_version, instance_id, pid, cwd, git_root, tty, machine, summary, registered_at, last_seen, parent_id, runtime, rings, blocked_on, blocked_since)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `),
    updateLastSeen: db.prepare(`UPDATE peers SET last_seen = ? WHERE id = ?`),
    updateSummary: db.prepare(`UPDATE peers SET summary = ? WHERE id = ?`),
    updateNickname: db.prepare(`UPDATE peers SET nickname = ? WHERE id = ?`),
    updateContext: db.prepare(`UPDATE peers SET context_window = ?, context_used = ?, context_note = ? WHERE id = ?`),
    updateHeartbeatContext: db.prepare(
      `UPDATE peers SET last_seen = ?, context_window = COALESCE(?, context_window), context_used = COALESCE(?, context_used) WHERE id = ?`,
    ),
    updateState: db.prepare(`UPDATE peers SET blocked_on = ?, blocked_since = ? WHERE id = ?`),
    deletePeer: db.prepare(`DELETE FROM peers WHERE id = ?`),
    deletePeerLease: db.prepare(`DELETE FROM peer_leases WHERE peer_id = ?`),
    selectPeerLease: db.prepare(`
      SELECT peer_id, instance_id, lease_id, expires_at, created_at, updated_at
      FROM peer_leases WHERE peer_id = ?
    `),
    insertPeerLease: db.prepare(`
      INSERT INTO peer_leases (peer_id, instance_id, lease_id, expires_at, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?)
    `),
    renewPeerLease: db.prepare(`
      UPDATE peer_leases SET expires_at = ?, updated_at = ?
      WHERE peer_id = ? AND instance_id = ? AND lease_id = ?
    `),
    selectAllPeers: db.prepare(`SELECT * FROM peers`),
    selectPeersByDirectory: db.prepare(`SELECT * FROM peers WHERE cwd = ?`),
    selectPeersByGitRoot: db.prepare(`SELECT * FROM peers WHERE git_root = ?`),
    selectPeersByMachine: db.prepare(`SELECT * FROM peers WHERE machine = ?`),
    selectSenderSnapshot: db.prepare(`SELECT nickname, machine, cwd, summary FROM peers WHERE id = ?`),
    selectPeerId: db.prepare(`SELECT id FROM peers WHERE id = ?`),
    selectSeenId: db.prepare(`SELECT id FROM peer_ids_seen WHERE id = ?`),
    insertSeenId: db.prepare(`INSERT OR IGNORE INTO peer_ids_seen (id, first_seen) VALUES (?, ?)`),
    selectNicknamedPeers: db.prepare(`SELECT id, nickname FROM peers WHERE nickname <> '' ORDER BY id`),
    insertMessage: db.prepare(`
      INSERT INTO messages (from_id, to_id, text, sent_at, delivered, kind, reply_to_id, client_message_id, from_nickname, from_machine, from_cwd, from_summary, channel)
      VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?)
    `),
    subscribeChannel: db.prepare(`
      INSERT OR REPLACE INTO channel_subscriptions (channel, peer_id, subscribed_at) VALUES (?, ?, ?)
    `),
    unsubscribeChannel: db.prepare(`DELETE FROM channel_subscriptions WHERE channel = ? AND peer_id = ?`),
    deletePeerSubscriptions: db.prepare(`DELETE FROM channel_subscriptions WHERE peer_id = ?`),
    selectChannelSubscribers: db.prepare(
      `SELECT peer_id FROM channel_subscriptions WHERE channel = ? ORDER BY subscribed_at ASC`,
    ),
    selectPeerChannels: db.prepare(
      `SELECT channel FROM channel_subscriptions WHERE peer_id = ? ORDER BY channel ASC`,
    ),
    purgeExpiredKv: db.prepare(`DELETE FROM kv_store WHERE expires_at IS NOT NULL AND expires_at <= ?`),
    selectKv: db.prepare(`SELECT key, value, owner_id, version, expires_at, updated_at FROM kv_store WHERE key = ?`),
    selectKvAll: db.prepare(
      `SELECT key, value, owner_id, version, expires_at, updated_at FROM kv_store ORDER BY key ASC LIMIT ?`,
    ),
    selectKvByPrefix: db.prepare(
      `SELECT key, value, owner_id, version, expires_at, updated_at FROM kv_store WHERE key LIKE ? ESCAPE '\\' ORDER BY key ASC LIMIT ?`,
    ),
    upsertKv: db.prepare(`
      INSERT OR REPLACE INTO kv_store (key, value, owner_id, version, expires_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?)
    `),
    deleteKv: db.prepare(`DELETE FROM kv_store WHERE key = ?`),
    selectMessageByClientId: db.prepare(
      "SELECT id, to_id, text, kind, reply_to_id FROM messages WHERE from_id = ? AND client_message_id = ?",
    ),
    selectMessageById: db.prepare("SELECT id, from_id, to_id, kind FROM messages WHERE id = ?"),
    selectMessageFullById: db.prepare(`SELECT ${MESSAGE_COLUMNS} FROM messages WHERE id = ?`),
    selectRepliesByParent: db.prepare(`SELECT ${MESSAGE_COLUMNS} FROM messages WHERE reply_to_id = ? ORDER BY id ASC`),
    selectDeadLetters: db.prepare(
      `SELECT ${MESSAGE_COLUMNS} FROM messages WHERE dead_lettered = 1 ORDER BY id DESC LIMIT ?`,
    ),
    selectDeadLettersByTo: db.prepare(
      `SELECT ${MESSAGE_COLUMNS} FROM messages WHERE dead_lettered = 1 AND to_id = ? ORDER BY id DESC LIMIT ?`,
    ),
    selectUndelivered: db.prepare(
      `SELECT ${MESSAGE_COLUMNS} FROM messages WHERE to_id = ? AND delivered = 0 AND dead_lettered = 0 ORDER BY sent_at ASC, id ASC`,
    ),
    markDelivered: db.prepare(`
      UPDATE messages
      SET delivered = 1, claim_expires_at = NULL, claimed_by_lease_fingerprint = NULL
      WHERE id = ?
    `),
    deadLetterExhausted: db.prepare(`
      UPDATE messages
      SET dead_lettered = 1, claim_expires_at = NULL, claimed_by_lease_fingerprint = NULL
      WHERE to_id = ?
        AND delivered = 0
        AND dead_lettered = 0
        AND (claim_expires_at IS NULL OR claim_expires_at <= ?)
        AND delivery_attempts >= ?
    `),
    selectClaimableMessages: db.prepare(`
      SELECT ${MESSAGE_COLUMNS}
      FROM messages
      WHERE to_id = ?
        AND delivered = 0
        AND dead_lettered = 0
        AND (claim_expires_at IS NULL OR claim_expires_at <= ?)
      ORDER BY sent_at ASC, id ASC
      LIMIT ${config.claimBatchSize}
    `),
    claimMessage: db.prepare(`
      UPDATE messages
      SET claim_expires_at = ?,
          claimed_by_lease_fingerprint = ?,
          delivery_attempts = delivery_attempts + 1
      WHERE id = ?
        AND delivered = 0
        AND dead_lettered = 0
        AND (claim_expires_at IS NULL OR claim_expires_at <= ?)
    `),
    ackClaimedMessage: db.prepare(`
      UPDATE messages
      SET delivered = 1, claim_expires_at = NULL, claimed_by_lease_fingerprint = NULL
      WHERE id = ?
        AND to_id = ?
        AND delivered = 0
        AND claimed_by_lease_fingerprint = ?
    `),
  };

  function removePeerRow(id: string): void {
    stmts.deletePeerSubscriptions.run(id);
    stmts.deletePeerLease.run(id);
    stmts.deletePeer.run(id);
  }

  function peerIsStale(peer: Pick<Peer, "last_seen">): boolean {
    const lastSeen = new Date(peer.last_seen).getTime();
    return !Number.isFinite(lastSeen) || Date.now() - lastSeen > config.stalePeerMs;
  }

  function touchPeer(id: string): void {
    stmts.updateLastSeen.run(new Date().toISOString(), id);
  }

  function cleanStalePeers(spareMessageId?: number): void {
    const peers = db.query("SELECT id, pid, machine, last_seen FROM peers").all() as {
      id: string;
      pid: number;
      machine: string;
      last_seen: string;
    }[];

    for (const peer of peers) {
      const deadLocal = peer.machine === config.localHostname && !pidAlive(peer.pid);
      if (!peerIsStale(peer) && !deadLocal) continue;
      removePeerRow(peer.id);
    }
    const orphanCutoff = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString();
    db.run(
      "DELETE FROM messages WHERE delivered = 0 AND sent_at < ? AND id <> ? AND to_id NOT IN (SELECT id FROM peers)",
      [orphanCutoff, spareMessageId ?? -1],
    );
    if (config.deliveredRetentionDays > 0) {
      const deliveredCutoff = new Date(
        Date.now() - config.deliveredRetentionDays * 24 * 60 * 60 * 1000,
      ).toISOString();
      db.run("DELETE FROM messages WHERE delivered = 1 AND sent_at < ? AND id <> ?", [
        deliveredCutoff,
        spareMessageId ?? -1,
      ]);
    }
    stmts.purgeExpiredKv.run(new Date().toISOString());
  }

  function getHealthStats() {
    const nowIso = new Date().toISOString();
    stmts.purgeExpiredKv.run(nowIso);
    const peers = (db.query("SELECT COUNT(*) AS n FROM peers").get() as { n: number }).n;
    const unread_messages = (
      db.query("SELECT COUNT(*) AS n FROM messages WHERE delivered = 0 AND dead_lettered = 0").get() as {
        n: number;
      }
    ).n;
    const dead_letter_messages = (
      db.query("SELECT COUNT(*) AS n FROM messages WHERE dead_lettered = 1").get() as { n: number }
    ).n;
    const active_leases = (
      db.query("SELECT COUNT(*) AS n FROM peer_leases WHERE expires_at > ?").get(nowIso) as {
        n: number;
      }
    ).n;
    const total_messages = (db.query("SELECT COUNT(*) AS n FROM messages").get() as { n: number }).n;
    const channels = (db.query("SELECT COUNT(DISTINCT channel) AS n FROM channel_subscriptions").get() as { n: number })
      .n;
    const kv_keys = (db.query("SELECT COUNT(*) AS n FROM kv_store").get() as { n: number }).n;
    return { peers, unread_messages, dead_letter_messages, active_leases, total_messages, channels, kv_keys };
  }

  function getDbSizeBytes(): number {
    if (config.dbPath === ":memory:") return 0;
    try {
      return statSync(config.dbPath).size;
    } catch {
      return 0;
    }
  }

  return {
    db,
    stmts,
    removePeerRow,
    peerIsStale,
    touchPeer,
    cleanStalePeers,
    getHealthStats,
    getDbSizeBytes,
    close: () => db.close(),
  };
}

export type BrokerDb = ReturnType<typeof createBrokerDb>;

import { Database } from "bun:sqlite";
import { mkdirSync, existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { createHash } from "node:crypto";
import {
  retention,
  type Snapshot,
  type Send,
  type RequestKey,
  type Check,
} from "./source.ts";
import { lookup } from "./transport.ts";

const root = join(homedir(), ".local/state/claude-peers");
const path = join(root, "pending-replies.sqlite");
type Address = { from: string; source: string };
export const idFor = (from: string, s: Send) =>
  createHash("sha256")
    .update([from, s.env, s.message].join("|"))
    .digest("hex")
    .slice(0, 20);
export function initQueue(db: Database) {
  db.run("PRAGMA busy_timeout=500");
  db.run(`CREATE TABLE IF NOT EXISTS pending (
    id TEXT PRIMARY KEY, origin TEXT NOT NULL, source TEXT NOT NULL, request TEXT NOT NULL,
    sent INTEGER NOT NULL, due INTEGER NOT NULL, offered INTEGER, active INTEGER DEFAULT 1)`);
  return db;
}
export function localQueue() {
  mkdirSync(root, { recursive: true, mode: 0o700 });
  return initQueue(new Database(path));
}

// Stage only addresses for native requests that demonstrably expected an answer.
// A bare send, steer, notification, or reconstructed receiver-only row is insufficient.
export function stage(db: Database, snapshot: Snapshot, enabledAt: number) {
  const { facts, env, at } = snapshot;
  const eligible = new Map<string, Send>();
  const checks = facts.filter(
    (f): f is Check =>
      f.kind === "wait" || f.kind === "read" || f.kind === "attempt",
  );
  for (const f of facts) {
    if (
      f.kind !== "send" ||
      f.delivery === "steered" ||
      f.at < Math.max(at - retention, enabledAt)
    )
      continue;
    const same = checks.filter(
      (c) =>
        c.source === f.source &&
        c.env === f.env &&
        c.target === f.target &&
        c.at >= f.at,
    );
    const waits = same.filter((c) => c.kind === "wait" && c.run === f.run);
    if (!f.expectsOutput && !waits.length) continue;
    if (
      waits.some(
        (c) =>
          c.output ||
          ["interrupted", "rolled_back", "cancelled"].includes(c.status ?? ""),
      )
    )
      continue;
    // A trimmed read following a completed wait is ambiguous. Prefer manual pickup.
    if (
      same.some(
        (c) =>
          c.kind === "attempt" &&
          waits.some((w) => w.status === "completed" && w.at <= c.at),
      )
    )
      continue;
    eligible.set(idFor(env, f), f);
  }
  db.transaction(() => {
    db.run("DELETE FROM pending WHERE sent<?", [at - retention]);
    db.run("UPDATE pending SET active=0 WHERE active=1 AND offered IS NULL");
    for (const [id, f] of eligible) {
      const request = {
        env: f.env,
        from: env,
        source: f.source,
        target: f.target,
        run: f.run,
        message: f.message,
        seen: checks
          .filter(
            (c) =>
              c.kind === "read" &&
              c.source === f.source &&
              c.target === f.target &&
              c.env === f.env &&
              c.run === f.run &&
              c.at >= f.at,
          )
          .flatMap((c) => c.answers ?? []),
      };
      db.run(
        `INSERT INTO pending(id,origin,source,request,sent,due) VALUES(?,?,?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET active=1,request=excluded.request WHERE offered IS NULL`,
        [id, env, f.source, JSON.stringify(request), f.at, f.at + 60_000],
      );
    }
  }).immediate();
}

// Consume at most one verified answer per inbox open. Reserve before I/O. No network
// or stdout contents enter the queue, broker or dashboard. CLI pickup stays available.
export async function nextReply(
  db: Database,
  address: Address,
  fetchAnswer = lookup,
  now = Date.now(),
) {
  db.run("PRAGMA busy_timeout=300");
  const row = db
    .query(
      `UPDATE pending SET due=? WHERE id=(
    SELECT id FROM pending WHERE origin=? AND source=? AND active=1 AND offered IS NULL
      AND sent>=? AND due<=? ORDER BY due,sent LIMIT 1) RETURNING id,request`,
    )
    .get(now + 90_000, address.from, address.source, now - retention, now) as {
    id: string;
    request: string;
  } | null;
  if (!row) return;
  const { seen, ...key } = JSON.parse(row.request) as RequestKey & {
    env: string;
    seen: string[];
  };
  if (key.from !== address.from || key.source !== address.source) return;
  const result = await fetchAnswer(key, address.from);
  const alreadyRead = !result.failed && seen.includes(result.answer);
  if (!result.failed && (!result.text.trim() || !result.answer)) return;
  const updated = db.run(
    "UPDATE pending SET offered=? WHERE id=? AND active=1 AND offered IS NULL AND due=? AND request=?",
    [alreadyRead ? 0 : now, row.id, now + 90_000, row.request],
  );
  if (!updated.changes || alreadyRead) return;
  if (result.failed)
    return {
      receipt: row.id,
      environmentId: key.env,
      threadId: key.target,
      runId: key.run,
      status: "failed" as const,
    };
  const { answer, text } = result;
  return {
    receipt: row.id,
    environmentId: key.env,
    threadId: key.target,
    runId: key.run,
    messageId: answer,
    text: text.slice(0, 12000),
    truncated: text.length > 12000,
  };
}

export async function recover(address: Address) {
  if (!existsSync(path)) return;
  const db = new Database(path, { create: false });
  try {
    return await nextReply(db, address);
  } finally {
    db.close();
  }
}

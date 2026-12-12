import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { pidAlive, userHome } from "./core.ts";

// An inherited CLI registration can run alongside T3's MCP. Elect a single
// tool publisher for this exact parent, thread and broker. No workspace locks.
export function elect(
  db: Database,
  key: string,
  pid: number,
  alive = pidAlive,
): boolean {
  db.run("PRAGMA busy_timeout=1500");
  db.run(
    "CREATE TABLE IF NOT EXISTS owners (key TEXT PRIMARY KEY,pid INTEGER NOT NULL)",
  );
  return db
    .transaction(() => {
      const owner = db.query("SELECT pid FROM owners WHERE key=?").get(key) as {
        pid: number;
      } | null;
      if (owner && owner.pid !== pid && alive(owner.pid)) return false;
      db.run("INSERT OR REPLACE INTO owners VALUES (?,?)", [key, pid]);
      return true;
    })
    .immediate();
}

export async function isPublisher(
  broker: string,
  legacy: boolean,
): Promise<boolean> {
  const thread = process.env.T3CODE_THREAD_ID;
  if (
    !thread ||
    process.ppid <= 1 ||
    process.env.CLAUDE_PEER_ID ||
    process.env.CODEX_PEER_ID
  )
    return true;
  if (legacy) await Bun.sleep(350);
  const key = createHash("sha256")
    .update(JSON.stringify([process.ppid, thread, broker]))
    .digest("hex");
  try {
    const root = join(userHome(), ".claude-peers");
    mkdirSync(root, { recursive: true, mode: 0o700 });
    const db = new Database(join(root, "publishers.sqlite"));
    let elected = false;
    try {
      elected = elect(db, key, process.pid);
      if (!elected) return false;
      process.once("exit", () => {
        try {
          db.run("DELETE FROM owners WHERE key=? AND pid=?", [
            key,
            process.pid,
          ]);
        } catch {}
        db.close();
      });
      return true;
    } finally {
      if (!elected) db.close();
    }
  } catch {
    return true;
  } // Local storage failure must not block a normal launch.
}

export function threadAddress() {
  const source = process.env.T3CODE_THREAD_ID;
  if (!source) return;
  try {
    const from = readFileSync(
      join(
        process.env.T3CODE_HOME || join(userHome(), ".t3"),
        "userdata",
        "environment-id",
      ),
      "utf8",
    ).trim();
    return { source, from };
  } catch {
    return;
  }
}

// Installed scanner or single-result lookup. T3 is always opened read-only.
import { localQueue, stage } from "./recovery.ts";
import { writeSync } from "node:fs";
import { openSource, resolveAnswer, scanner } from "./source.ts";
// SSH pipes can be non-blocking. Drain every byte or fail the reader so its
// supervisor reconnects instead of interpreting a partial snapshot as a result.
async function emitLine(line: string) {
  const bytes = Buffer.from(line + "\n");
  const deadline = Date.now() + 30_000;
  for (let n = 0; n < bytes.length; ) {
    if (Date.now() > deadline) throw Error("reader output stalled");
    try {
      const size = writeSync(1, bytes, n, Math.min(16384, bytes.length - n));
      if (size === 0) throw Error("closed output");
      n += size;
    } catch (e: any) {
      if (e.code !== "EAGAIN" && e.code !== "EWOULDBLOCK") throw e;
      await Bun.sleep(5);
    }
  }
}
const { db, env } = openSource();
const arg = process.argv[2];
if (arg && arg !== "once") {
  const item = JSON.parse(Buffer.from(arg, "base64url").toString("utf8"));
  if (item.env !== env) throw Error("Wrong host");
  const result = resolveAnswer(db, item, env);
  await emitLine(
    JSON.stringify({ env, run: item.run, message: item.message, ...result }),
  );
  db.close();
} else {
  const scan = scanner(db, env);
  let queue: ReturnType<typeof localQueue> | undefined;
  let enabledAt = Date.now();
  if (!arg) {
    if (process.platform !== "win32") process.umask(0o077);
    try {
      queue = localQueue();
      queue.run(
        "CREATE TABLE IF NOT EXISTS rollout (id INTEGER PRIMARY KEY, since INTEGER NOT NULL)",
      );
      queue.run("INSERT OR IGNORE INTO rollout VALUES (1,?)", [enabledAt]);
      enabledAt = (
        queue.query("SELECT since FROM rollout WHERE id=1").get() as {
          since: number;
        }
      ).since;
    } catch {
      queue = undefined;
    }
  }
  // Close the SQLite connection if the controller hangs up.
  process.stdout.on("error", () => process.exit(1));
  let previous = "";
  for (;;) {
    const snapshot = scan();
    // A provider can omit a send but retain its wait/read. Keep that evidence.
    const facts = snapshot.facts;
    const hash = Bun.hash(JSON.stringify(facts)).toString();
    let recovery = !!queue;
    if (queue && hash !== previous) {
      try {
        stage(queue, snapshot, enabledAt);
      } catch {
        recovery = false;
      }
    }
    let offered: string[] = [];
    if (queue)
      try {
        offered = (
          queue.query("SELECT id FROM pending WHERE offered>0").all() as {
            id: string;
          }[]
        ).map((r) => r.id);
      } catch {
        recovery = false;
      }
    await emitLine(
      JSON.stringify({
        env,
        at: snapshot.at,
        offered,
        recovery,
        ...(hash === previous ? {} : { facts }),
      }),
    );
    if (arg === "once") break;
    previous = recovery ? hash : "";
    await Bun.sleep(15_000);
  }
}

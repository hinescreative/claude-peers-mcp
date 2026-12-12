// Standalone, bundled in memory. Only this reader runs on a T3 host.
import { writeSync } from "node:fs";
import { openSource, pickup, scanner } from "./source.ts";
const { db, env } = openSource();
const arg = process.argv[2];
if (arg && arg !== "once") {
  const item = JSON.parse(Buffer.from(arg, "base64url").toString("utf8"));
  if (item.env !== env) throw Error("Wrong host");
  process.stdout.write(pickup(db, item, env));
  db.close();
} else {
  const scan = scanner(db, env);
  // Close the SQLite connection if the controller hangs up.
  process.stdout.on("error", () => process.exit(1));
  let previous = "";
  for (;;) {
    const snapshot = scan();
    const sources = new Set(
      snapshot.facts.filter((f) => f.kind === "send").map((f) => f.source),
    );
    const facts = snapshot.facts.filter(
      (f) => f.kind === "incoming" || sources.has(f.source),
    );
    const hash = Bun.hash(JSON.stringify(facts)).toString();
    const bytes = Buffer.from(
      JSON.stringify({
        env,
        at: snapshot.at,
        ...(hash === previous ? {} : { facts }),
      }) + "\n",
    );
    let n = 0;
    while (n < bytes.length) n += writeSync(1, bytes, n, bytes.length - n);
    if (arg === "once") break;
    previous = hash;
    await Bun.sleep(15_000);
  }
}

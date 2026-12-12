import { join } from "node:path";
import { mkdirSync, renameSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { ledger, publicReport, type Fleet } from "./ledger.ts";
import { valid, type Snapshot } from "./source.ts";
import { readerCommand } from "./transport.ts";

const root = join(homedir(), ".local", "state", "claude-peers");
const report = join(root, "t3-receipts.json");
const hosts = (process.env.PEERS_T3_HOSTS ?? "local")
  .split(",")
  .map((v) => v.trim());
const windows = new Set(
  (process.env.PEERS_T3_WINDOWS ?? "").split(",").map((v) => v.trim()),
);
if (
  hosts.some((h) => !/^\w[\w-]{0,48}$/.test(h)) ||
  hosts.length !== new Set(hosts).size
)
  throw Error("Invalid hosts");

const fleet: Fleet = new Map();

// Only trusted operator-configured aliases can select a destination. The command
// is fixed; an optional pickup handle is encoded as a single shell-safe argument.
function start(host: string, handle?: unknown, once = false) {
  if (!hosts.includes(host)) throw Error("Unconfigured host");
  const args = handle
    ? [Buffer.from(JSON.stringify(handle)).toString("base64url")]
    : once
      ? ["once"]
      : [];
  const cmd = readerCommand(host, windows.has(host), args[0]);
  return Bun.spawn(cmd, {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "ignore",
  });
}

function save() {
  const snapshot = publicReport(fleet, hosts);
  mkdirSync(root, { recursive: true, mode: 0o700 });
  writeFileSync(report + ".tmp", JSON.stringify(snapshot), { mode: 0o600 });
  renameSync(report + ".tmp", report);
}

async function watch(host: string, once: boolean) {
  let backoff = 15_000;
  do {
    const proc = start(host, undefined, once);
    let watchdog = setTimeout(() => proc.kill(), 45_000);
    try {
      let buf = "";
      const decoder = new TextDecoder();
      for await (const chunk of proc.stdout) {
        buf += decoder.decode(chunk, { stream: true });
        if (buf.length > 8 * 1024 * 1024) throw Error("Snapshot too large");
        let pos: number;
        while ((pos = buf.indexOf("\n")) !== -1) {
          const line = buf.slice(0, pos);
          buf = buf.slice(pos + 1);
          const s: Snapshot = JSON.parse(line);
          if (!valid(s.env) || !Number.isFinite(s.at))
            throw Error("Invalid snapshot");
          const prior = fleet.get(host);
          if (!s.facts && prior?.env === s.env) s.facts = prior.facts;
          if (!Array.isArray(s.facts)) throw Error("Incomplete snapshot");
          const skew = Math.abs(s.at - Date.now()) > 60_000;
          fleet.set(host, { ...s, at: Date.now(), skew });
          backoff = 15_000;
          if (once) return;
          clearTimeout(watchdog);
          watchdog = setTimeout(() => proc.kill(), 45_000);
        }
      }
    } catch {
      /* Never log raw tool output or credentials. */
    } finally {
      clearTimeout(watchdog);
      proc.kill();
      await proc.exited;
    }
    console.error("T3 reader unavailable:", host);
    if (!once) {
      await Bun.sleep(backoff);
      backoff = Math.min(300_000, backoff * 2);
    }
  } while (!once);
}

const [command = "list", id] = process.argv.slice(2);
if (command === "watch") {
  setInterval(save, 5_000);
  await Promise.all(hosts.map((h) => watch(h, false)));
} else if (command === "list" || command === "pickup") {
  await Promise.all(hosts.map((h) => watch(h, true)));
  if (command === "list") {
    console.log(JSON.stringify(publicReport(fleet, hosts)));
    if (fleet.size !== hosts.length) process.exitCode = 1;
  } else {
    const item = ledger(fleet).find((r) => r.id === id);
    if (!item?.handle || !item.toHost)
      throw Error("No exact, available receipt");
    const proc = start(item.toHost, { ...item.handle, env: item.env });
    const timer = setTimeout(() => proc.kill(), 20_000);
    const payload = await new Response(proc.stdout).text();
    clearTimeout(timer);
    if ((await proc.exited) || !payload) throw Error("Could not verify answer");
    const r = JSON.parse(payload);
    if (
      r.env !== item.env ||
      r.run !== item.run ||
      r.message !== item.handle.message ||
      r.answer !== item.handle.answer ||
      !r.text
    )
      throw Error("Mismatched answer");
    console.log(JSON.stringify({ id, answer: r.text }));
  }
} else throw Error("Expected watch, list or pickup <id>");

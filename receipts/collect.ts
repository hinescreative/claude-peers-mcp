import { join } from "node:path";
import { mkdirSync, renameSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { ledger, publicReport, type Fleet } from "./ledger.ts";
import { valid, type Snapshot } from "./source.ts";
import { readerCommand, readerFailure } from "./transport.ts";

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
    stderr: handle ? ("ignore" as const) : ("pipe" as const),
  });
}

function save() {
  const snapshot = publicReport(fleet, hosts);
  mkdirSync(root, { recursive: true, mode: 0o700 });
  writeFileSync(report + ".tmp", JSON.stringify(snapshot), { mode: 0o600 });
  renameSync(report + ".tmp", report);
}

// Never put raw stderr, tool output or command arguments in the journal.
async function classify(stream: ReadableStream<Uint8Array> | undefined) {
  if (!stream) return "";
  let tail = "";
  try {
    for await (const part of stream) {
      tail = (tail + new TextDecoder().decode(part)).slice(-4096);
    }
  } catch {
    return "diagnostic-stream";
  }
  return readerFailure(tail);
}

async function watch(host: string, once: boolean) {
  let backoff = 15_000;
  do {
    let reason = "spawn";
    let exit: number | undefined;
    try {
      const proc = start(host, undefined, once);
      const diagnostic = classify(proc.stderr);
      let expired = false;
      const expire = () => {
        expired = true;
        proc.kill();
      };
      let watchdog = setTimeout(expire, 45_000);
      try {
        let buf = "";
        let priorSkew = false;
        let priorQueue = true;
        const decoder = new TextDecoder();
        reason = "connection closed";
        for await (const chunk of proc.stdout) {
          buf += decoder.decode(chunk, { stream: true });
          if (buf.length > 8 * 1024 * 1024) {
            reason = "snapshot too large";
            break;
          }
          let pos: number;
          while ((pos = buf.indexOf("\n")) !== -1) {
            const line = buf.slice(0, pos);
            buf = buf.slice(pos + 1);
            reason = "malformed snapshot";
            const s: Snapshot = JSON.parse(line);
            if (!valid(s.env) || !Number.isFinite(s.at)) throw Error();
            const prior = fleet.get(host);
            if (!s.facts && prior?.env === s.env) s.facts = prior.facts;
            if (!Array.isArray(s.facts)) {
              reason = "missing initial facts";
              throw Error();
            }
            const now = Date.now();
            const skew = Math.abs(s.at - now) > 60_000;
            if (!once && skew && !priorSkew)
              console.error(
                "T3 reader clock offset (seconds)",
                host,
                Math.round((s.at - now) / 1000),
              );
            if (!once && !s.recovery && priorQueue)
              console.error("T3 reader recovery queue unavailable", host);
            priorSkew = skew;
            priorQueue = !!s.recovery;
            fleet.set(host, { ...s, at: now, skew });
            backoff = 15_000;
            if (once) return;
            clearTimeout(watchdog);
            watchdog = setTimeout(expire, 45_000);
            reason = "connection closed";
          }
        }
        if (buf && reason === "connection closed") reason = "partial snapshot";
      } finally {
        clearTimeout(watchdog);
        if (proc.exitCode === null) proc.kill();
        exit = await proc.exited;
        const hint = await diagnostic;
        if (expired) reason = "no snapshot for 45s";
        else if (hint && reason === "connection closed") reason = hint;
      }
    } catch {
      /* reason is always a fixed string */
    }
    console.error(
      "T3 reader unavailable",
      host,
      reason,
      "exit",
      exit ?? "unknown",
    );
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

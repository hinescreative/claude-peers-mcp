import { Database } from "bun:sqlite";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { BodyError, checkBearerHeader, readLimitedJson, userHome } from "./core.ts";

export class Mailbox {
  db: Database;

  constructor(path: string) {
    this.db = new Database(path);
    this.db.run("PRAGMA journal_mode=WAL");
    this.db.run("PRAGMA synchronous=FULL");
    this.db.run("CREATE TABLE IF NOT EXISTS mail (id INTEGER PRIMARY KEY, message TEXT NOT NULL, acked INTEGER NOT NULL DEFAULT 0)");
    this.db.run("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
  }

  get(key: string): string | undefined {
    return (this.db.query("SELECT value FROM meta WHERE key=?").get(key) as { value?: string } | null)?.value;
  }

  set(key: string, value: string): void {
    this.db.query("INSERT OR REPLACE INTO meta VALUES (?,?)").run(key, value);
  }

  save(messages: any[]): void {
    this.db.transaction(() => {
      for (const m of messages) {
        this.db.query("INSERT OR IGNORE INTO mail(id,message) VALUES (?,?)").run(m.id, JSON.stringify(m));
      }
    })();
  }

  unread(): any[] {
    return this.db
      .query("SELECT message FROM mail WHERE acked=0 ORDER BY id")
      .all()
      .map((r: any) => JSON.parse(r.message));
  }

  ack(ids: number[]): number {
    return this.db.transaction(() => {
      let n = 0;
      for (const id of ids) {
        n += this.db.query("UPDATE mail SET acked=1 WHERE id=? AND acked=0").run(id).changes;
      }
      if (n && (this.db.query("SELECT count(*) AS n FROM mail WHERE acked=0").get() as { n: number }).n === 0) {
        // A new empty -> non-empty burst rings immediately, even inside the old cooldown.
        this.set("bell.last_attempt", "0");
        this.set("bell.last_missing", "0");
      }
      return n;
    })();
  }

  close(): void {
    this.db.close(true);
  }
}

export function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}

// Save first. A failed or short broker ack leaves the rows local so the next claim dedupes by id.
export async function storeClaimed(
  mail: Mailbox,
  messages: any[],
  ack: (ids: number[]) => Promise<{ acked: number }>,
): Promise<number> {
  mail.save(messages);
  const a = await ack(messages.map((m) => m.id));
  if (a.acked !== messages.length) throw new Error("broker ack incomplete; messages retained locally");
  return a.acked;
}

export interface HostedInboxConfig {
  peerId: string;
  nickname: string;
  summary: string;
  serverName: string;
  defaultStateSubdir: string;
  stateEnvVar: string;
  host: string;
  port: number;
  machine: string;
  brokerUrl: string;
  token: string;
  checkDescription: string;
  ring: (mail: Mailbox, state: string) => Promise<void>;
  logPrefix: string;
}

const stamp = () => new Date().toLocaleString("en-US", { timeZone: "America/Chicago", hour12: true });

export async function runHostedInbox(config: HostedInboxConfig): Promise<never> {
  process.umask(0o077);
  const log = (s: string) => console.log(`[${stamp()}] [${config.logPrefix}] ${s}`);
  const state = process.env[config.stateEnvVar] ?? join(userHome(), config.defaultStateSubdir);
  mkdirSync(state, { recursive: true, mode: 0o700 });
  const mail = new Mailbox(join(state, "mailbox.sqlite"));
  const brokerURL = config.brokerUrl.replace(/\/$/, "");
  const instance = mail.get("instance") ?? crypto.randomUUID();
  mail.set("instance", instance);
  let lease = mail.get("lease");
  const credentials = () => ({ id: config.peerId, instance_id: instance, lease_id: lease });

  async function broker(route: string, body: unknown) {
    const res = await fetch(brokerURL + route, {
      method: "POST",
      headers: { Authorization: `Bearer ${config.token}`, "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(10_000),
      redirect: "error",
    });
    if (!res.ok) throw new Error(`broker ${route}: HTTP ${res.status}`);
    return res.json() as Promise<any>;
  }

  async function register() {
    const r = await broker("/register", {
      ...credentials(),
      requested_id: config.peerId,
      payload_version: 2,
      nickname: config.nickname,
      pid: process.pid,
      cwd: process.cwd(),
      git_root: null,
      tty: null,
      machine: config.machine,
      tier: "infrastructure",
      summary: config.summary,
      runtime: "hosted",
    });
    if (r.id !== config.peerId || r.role !== "owner" || !r.lease_id) {
      throw new Error(`broker did not grant the ${config.peerId} lease`);
    }
    lease = r.lease_id;
    mail.set("lease", lease!);
  }

  async function collect() {
    const r = await broker("/claim-messages", credentials());
    const messages = r.messages ?? [];
    if (!messages.length) return;
    const needsLookup = messages.some((m: any) => !m.from_machine);
    let peers: any[] = [];
    if (needsLookup) {
      try {
        peers = await broker("/list-peers", { scope: "fleet", cwd: "/", git_root: null });
      } catch {
        /* Keep mail even if the directory is unavailable. */
      }
    }
    const stamped = messages.map((m: any) => ({
      ...m,
      machine: m.from_machine ?? peers.find((p) => p.id === m.from_id)?.machine ?? "unknown",
    }));
    await storeClaimed(mail, stamped, (ids) => broker("/ack-messages", { ...credentials(), message_ids: ids }));
    log(`stored ${messages.length} message(s); unread=${mail.unread().length}`);
  }

  async function tick() {
    try {
      try {
        const r = await broker("/heartbeat", credentials());
        if (!r.found) await register();
      } catch {
        await register();
      }
      await collect();
    } catch (e: any) {
      log(e?.message?.startsWith("broker ") ? e.message : "broker cycle failed");
    }
    await config.ring(mail, state);
  }

  await register();

  const tools = [
    { name: "check_messages", description: config.checkDescription, inputSchema: { type: "object", properties: {} } },
    {
      name: "ack_messages",
      description: "Acknowledge only after filing durably.",
      inputSchema: {
        type: "object",
        properties: { message_ids: { type: "array", items: { type: "integer", minimum: 1 } } },
        required: ["message_ids"],
      },
    },
  ];

  function rpc(msg: any): any {
    const id = msg?.id ?? null;
    if (msg?.jsonrpc !== "2.0") return { jsonrpc: "2.0", id, error: { code: -32600, message: "invalid request" } };
    const result = (r: any) => ({ jsonrpc: "2.0", id, result: r });
    if (msg.method === "initialize") {
      return result({
        protocolVersion: "2025-03-26",
        capabilities: { tools: {} },
        serverInfo: { name: config.serverName, version: "1.0.0" },
      });
    }
    if (msg.method === "notifications/initialized") return null;
    if (msg.method === "ping") return result({});
    if (msg.method === "tools/list") return result({ tools });
    if (msg.method === "tools/call") {
      const { name, arguments: args } = msg.params ?? {};
      let out: any;
      if (name === "check_messages") {
        out = { messages: mail.unread() };
      } else if (
        name === "ack_messages" &&
        Array.isArray(args?.message_ids) &&
        args.message_ids.every((n: any) => Number.isSafeInteger(n) && n > 0)
      ) {
        out = { ok: true, acked: mail.ack(args.message_ids) };
      } else {
        return result({ isError: true, content: [{ type: "text", text: "unknown tool or invalid message_ids" }] });
      }
      return result({ content: [{ type: "text", text: JSON.stringify(out) }] });
    }
    return { jsonrpc: "2.0", id, error: { code: -32601, message: "method not found" } };
  }

  const server = Bun.serve({
    hostname: config.host,
    port: config.port,
    async fetch(req) {
      if (!checkBearerHeader(req.headers.get("Authorization"), config.token)) {
        return Response.json({ error: "unauthorized" }, { status: 401 });
      }
      const path = new URL(req.url).pathname;
      if (req.method === "GET" && path === "/health") {
        return Response.json({ status: "ok", peer_id: config.peerId, unread: mail.unread().length });
      }
      if (req.method !== "POST" || path !== "/mcp") {
        return new Response("not found", { status: 404 });
      }
      let msg: unknown;
      try {
        msg = await readLimitedJson(req);
      } catch (e) {
        if (e instanceof BodyError) {
          return Response.json({ error: e.message }, { status: e.status });
        }
        return Response.json({ error: "invalid JSON" }, { status: 400 });
      }
      const r = rpc(msg);
      return r === null ? new Response(null, { status: 202 }) : Response.json(r);
    },
  });

  const shutdown = () => {
    server.stop(true);
    mail.close();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  log(`listening ${server.hostname}:${server.port} as ${config.peerId}`);
  // One loop prevents overlapping claims, heartbeats and doorbell POSTs.
  while (true) {
    await tick();
    await Bun.sleep(5_000);
  }
}

import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const ROOT_DIR = resolve(import.meta.dir);
setDefaultTimeout(20_000);

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) {
    await cleanup();
  }
});

function freePort(): number {
  const probe = Bun.serve({ port: 0, fetch: () => new Response("") });
  const port = probe.port ?? 0;
  probe.stop(true);
  return port;
}

function cleanEnv(extra: Record<string, string> = {}) {
  return {
    ...process.env,
    CLAUDE_CODE_MESSAGING_SOCKET: "",
    CLAUDE_CODE_MESSAGING_TOKEN: "",
    CLAUDE_PEERS_TOKEN: "",
    CLAUDE_PEERS_TOKENS: "",
    CLAUDE_PEERS_TOKENS_FILE: "",
    CLAUDE_PEERS_ADMIN_TOKEN: "",
    CLAUDE_PEERS_ADMIN_TOKENS: "",
    CLAUDE_PEERS_REQUIRE_AUTH: "",
    CLAUDE_PEERS_BROKER_URL: "",
    CLAUDE_PEERS_DASHBOARD_TOKEN: "",
    CLAUDE_PEERS_CF_ACCESS_TEAM_DOMAIN: "",
    CLAUDE_PEERS_CF_ACCESS_AUD: "",
    CLAUDE_PEERS_DASHBOARD_ALLOWED_EMAILS: "",
    LEAD_WAKE_URL: "",
    OPENAI_API_KEY: "",
    ...extra,
  };
}

async function startIsolatedBroker(extraEnv: Record<string, string> = {}) {
  const dir = mkdtempSync(join(tmpdir(), "claude-peers-v05-"));
  const port = freePort();
  const dbPath = join(dir, "broker.db");
  const base = `http://127.0.0.1:${port}`;
  const proc = Bun.spawn(["bun", "broker.ts"], {
    cwd: ROOT_DIR,
    env: cleanEnv({
      CLAUDE_PEERS_HOST: "127.0.0.1",
      CLAUDE_PEERS_PORT: String(port),
      CLAUDE_PEERS_DB: dbPath,
      ...extraEnv,
    }),
    stdout: "ignore",
    stderr: "pipe",
  });

  cleanups.push(async () => {
    proc.kill();
    await proc.exited;
    rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 });
  });

  for (let i = 0; i < 80; i++) {
    try {
      if ((await fetch(`${base}/health`)).ok) break;
    } catch {}
    await Bun.sleep(25);
  }

  async function post(path: string, body: unknown, token?: string): Promise<{ status: number; json: any }> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (token) headers.Authorization = `Bearer ${token}`;
    const res = await fetch(`${base}${path}`, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() };
  }

  return { dir, port, dbPath, base, proc, post };
}

async function startIsolatedDashboard(brokerUrl: string, extraEnv: Record<string, string> = {}) {
  const port = freePort();
  const base = `http://127.0.0.1:${port}`;
  const proc = Bun.spawn(["bun", "dashboard-server.ts"], {
    cwd: ROOT_DIR,
    env: cleanEnv({
      CLAUDE_PEERS_DASHBOARD_HOST: "127.0.0.1",
      CLAUDE_PEERS_DASHBOARD_PORT: String(port),
      CLAUDE_PEERS_BROKER_URL: brokerUrl,
      ...extraEnv,
    }),
    stdout: "ignore",
    stderr: "pipe",
  });

  cleanups.push(async () => {
    proc.kill();
    await proc.exited;
  });

  for (let i = 0; i < 80; i++) {
    try {
      if ((await fetch(`${base}/api/health`)).ok) break;
    } catch {}
    await Bun.sleep(25);
  }
  return { port, base, proc };
}

async function openSseCollector(url: string, headers: Record<string, string> = {}) {
  const ac = new AbortController();
  const res = await fetch(url, { headers: { Accept: "text/event-stream", ...headers }, signal: ac.signal });
  const events: Array<{ event: string; data: any }> = [];

  const pump = (async () => {
    if (!res.body) return;
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buf = "";
    let curEvent = "message";
    let dataLines: string[] = [];
    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        let nl = buf.indexOf("\n");
        while (nl !== -1) {
          const line = buf.slice(0, nl).replace(/\r$/, "");
          buf = buf.slice(nl + 1);
          if (line === "") {
            if (dataLines.length > 0) {
              const raw = dataLines.join("\n");
              let parsed: any = raw;
              try {
                parsed = JSON.parse(raw);
              } catch {}
              events.push({ event: curEvent, data: parsed });
              curEvent = "message";
              dataLines = [];
            }
          } else if (line.startsWith("event:")) {
            curEvent = line.slice(6).trim();
          } else if (line.startsWith("data:")) {
            dataLines.push(line.slice(5).trim());
          }
          nl = buf.indexOf("\n");
        }
      }
    } catch {
      // Aborted intentionally
    }
  })();

  cleanups.push(async () => {
    ac.abort();
    await pump.catch(() => {});
  });

  async function waitFor(predicate: (e: { event: string; data: any }) => boolean, timeoutMs = 4000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const found = events.find(predicate);
      if (found) return found;
      await Bun.sleep(20);
    }
    throw new Error(`Timed out waiting for SSE event. Received: ${JSON.stringify(events.map((e) => e.event))}`);
  }

  return { res, events, waitFor, close: () => ac.abort() };
}

class StdioMcpHarness {
  readonly proc: Bun.Subprocess<"pipe", "pipe", "pipe">;
  private readonly rpcMessages: Array<{ id?: number; method?: string; params?: any; result?: any; error?: any }> = [];
  private readonly stdoutPump: Promise<void>;
  private rpcId = 1;

  constructor(script: string, env: Record<string, string>) {
    const proc = Bun.spawn(["bun", script], {
      cwd: ROOT_DIR,
      env: cleanEnv(env),
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
    });
    this.proc = proc;
    this.stdoutPump = (async () => {
      const reader = proc.stdout.getReader();
      const dec = new TextDecoder();
      let buf = "";
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        let nl = buf.indexOf("\n");
        while (nl !== -1) {
          const line = buf.slice(0, nl).trim();
          buf = buf.slice(nl + 1);
          if (line.startsWith("{")) {
            try {
              this.rpcMessages.push(JSON.parse(line));
            } catch {}
          }
          nl = buf.indexOf("\n");
        }
      }
    })();

    cleanups.push(async () => {
      try {
        proc.stdin.end();
      } catch {}
      try {
        proc.kill();
      } catch {}
      await proc.exited.catch(() => {});
      await this.stdoutPump.catch(() => {});
    });
  }

  send(msg: Record<string, unknown>) {
    this.proc.stdin.write(JSON.stringify(msg) + "\n");
  }

  async request(method: string, params: Record<string, unknown> = {}, timeoutMs = 6000) {
    const id = this.rpcId++;
    this.send({ jsonrpc: "2.0", id, method, params });
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const idx = this.rpcMessages.findIndex((m) => m.id === id);
      if (idx !== -1) return this.rpcMessages.splice(idx, 1)[0]!;
      await Bun.sleep(15);
    }
    throw new Error(`Timed out waiting for MCP response to ${method}`);
  }

  async initialize() {
    await this.request("initialize", {
      protocolVersion: "2024-11-05",
      capabilities: {},
      clientInfo: { name: "v05-test", version: "1.0.0" },
    });
    this.send({ jsonrpc: "2.0", method: "notifications/initialized" });
  }

  async callTool(name: string, args: Record<string, unknown> = {}) {
    const resp = await this.request("tools/call", { name, arguments: args });
    return resp.result as { content?: Array<{ type: string; text: string }>; isError?: boolean };
  }

  async waitRegistered(timeoutMs = 5000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const res = await this.callTool("peer_status", {});
      try {
        const parsed = JSON.parse(res.content?.[0]?.text ?? "{}");
        if (parsed.id) return parsed.id as string;
      } catch {}
      await Bun.sleep(40);
    }
    throw new Error("Timed out waiting for MCP peer registration");
  }

  async waitForNotification(method: string, predicate?: (params: any) => boolean, timeoutMs = 5000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const found = this.rpcMessages.find(
        (m) => m.method === method && (!predicate || predicate(m.params)),
      );
      if (found) return found;
      await Bun.sleep(20);
    }
    throw new Error(`Timed out waiting for MCP notification ${method}`);
  }
}

describe("claude-peers v0.5.0 Mission Control & Fleet Nervous System", () => {
  test("GET /events enforces auth and streams live fleet events (peers, messages, channels, kv)", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "sse-tok" });

    const unauth = await fetch(`${broker.base}/events`);
    expect(unauth.status).toBe(401);

    const caps = await broker.post("/capabilities", {}, "sse-tok");
    expect(caps.status).toBe(200);
    expect(caps.json.sse_events).toBe(true);
    expect(caps.json.channels).toBe(true);
    expect(caps.json.blackboard).toBe(true);

    const sse = await openSseCollector(`${broker.base}/events`, { Authorization: "Bearer sse-tok" });
    expect(sse.res.status).toBe(200);
    expect(sse.res.headers.get("content-type")).toContain("text/event-stream");

    const hello = await sse.waitFor((e) => e.event === "hello");
    expect(hello.data.version).toBe("0.5.0");

    const regA = await broker.post(
      "/register",
      { requested_id: "p-alpha", pid: process.pid, cwd: ROOT_DIR, git_root: ROOT_DIR, machine: "lab", nickname: "alpha" },
      "sse-tok",
    );
    expect(regA.status).toBe(200);
    const regB = await broker.post(
      "/register",
      { requested_id: "p-beta", pid: process.pid, cwd: ROOT_DIR, git_root: ROOT_DIR, machine: "lab", nickname: "beta" },
      "sse-tok",
    );
    expect(regB.status).toBe(200);
    const regEvt = await sse.waitFor((e) => e.event === "peer.registered" && e.data.data?.id === "p-beta");
    expect(regEvt.data.data.nickname).toBe("beta");

    await broker.post("/send-message", { from_id: "p-alpha", to_id: "p-beta", text: "ping over sse" }, "sse-tok");
    const msgEvt = await sse.waitFor((e) => e.event === "message.sent" && e.data.data?.to_id === "p-beta");
    expect(msgEvt.data.data.preview).toContain("ping over sse");

    await broker.post("/channel-subscribe", { id: "p-beta", channel: "deploy" }, "sse-tok");
    await broker.post("/channel-publish", { from_id: "p-alpha", channel: "deploy", text: "v0.5 rolling out" }, "sse-tok");
    const pubEvt = await sse.waitFor((e) => e.event === "channel.published" && e.data.data?.channel === "deploy");
    expect(pubEvt.data.data.sent_count).toBe(1);

    await broker.post("/kv-set", { key: "lock:release", value: "p-alpha", owner_id: "p-alpha", if_absent: true }, "sse-tok");
    const kvSetEvt = await sse.waitFor((e) => e.event === "kv.set" && e.data.data?.key === "lock:release");
    expect(kvSetEvt.data.data.version).toBe(1);

    await broker.post("/kv-delete", { key: "lock:release", owner_id: "p-alpha" }, "sse-tok");
    await sse.waitFor((e) => e.event === "kv.deleted" && e.data.data?.key === "lock:release");
  });

  test("Topic Pub/Sub channels route to subscribers, wake long-poll immediately, and clean up on unregister", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "chan-tok" });
    const regA = await broker.post(
      "/register",
      {
        requested_id: "sub-a",
        payload_version: 2,
        instance_id: "inst-sub-a",
        pid: process.pid,
        cwd: ROOT_DIR,
        git_root: ROOT_DIR,
        machine: "m1",
        nickname: "sub-a",
      },
      "chan-tok",
    );
    const regB = await broker.post(
      "/register",
      {
        requested_id: "sub-b",
        payload_version: 2,
        instance_id: "inst-sub-b",
        pid: process.pid,
        cwd: ROOT_DIR,
        git_root: ROOT_DIR,
        machine: "m2",
        nickname: "sub-b",
      },
      "chan-tok",
    );
    expect(regA.status).toBe(200);
    expect(regB.status).toBe(200);

    const subRes = await broker.post(
      "/channel-subscribe",
      { id: "sub-b", instance_id: "inst-sub-b", lease_id: regB.json.lease_id, channel: "#Alerts-Prod" },
      "chan-tok",
    );
    expect(subRes.status).toBe(200);
    expect(subRes.json.channel).toBe("alerts-prod");

    // Start long-poll on sub-b before publishing
    const t0 = Date.now();
    const claimPromise = broker.post(
      "/claim-messages",
      { id: "sub-b", instance_id: "inst-sub-b", lease_id: regB.json.lease_id, wait_ms: 4000 },
      "chan-tok",
    );
    await Bun.sleep(60);

    const pubRes = await broker.post(
      "/channel-publish",
      {
        from_id: "sub-a",
        instance_id: "inst-sub-a",
        lease_id: regA.json.lease_id,
        channel: "alerts-prod",
        text: "canary green",
      },
      "chan-tok",
    );
    expect(pubRes.status).toBe(200);
    expect(pubRes.json.sent_count).toBe(1);
    expect(pubRes.json.recipients).toHaveLength(1);

    const claimed = await claimPromise;
    expect(Date.now() - t0).toBeLessThan(1500);
    expect(claimed.json.messages).toHaveLength(1);
    expect(claimed.json.messages[0].channel).toBe("alerts-prod");
    expect(claimed.json.messages[0].text).toContain("[#alerts-prod]");
    expect(claimed.json.messages[0].text).toContain("canary green");

    const listRes = await broker.post("/channels", {}, "chan-tok");
    expect(listRes.status).toBe(200);
    const ch = listRes.json.channels.find((c: any) => c.channel === "alerts-prod");
    expect(ch).toBeDefined();
    expect(ch.subscriber_count).toBe(1);
    expect(ch.message_count).toBeGreaterThanOrEqual(1);

    // Unregistering sub-b removes its subscriptions cleanly
    await broker.post("/unregister", { id: "sub-b", instance_id: "inst-sub-b", lease_id: regB.json.lease_id }, "chan-tok");
    const afterUnreg = await broker.post("/channels", {}, "chan-tok");
    const chAfter = afterUnreg.json.channels.find((c: any) => c.channel === "alerts-prod");
    expect(chAfter?.subscriber_count ?? 0).toBe(0);
  });

  test("Fleet Blackboard KV supports atomic if_absent locks, TTL expiry, CAS expected_version, and owner fencing", async () => {
    const broker = await startIsolatedBroker({
      CLAUDE_PEERS_TOKEN: "kv-tok",
      CLAUDE_PEERS_ADMIN_TOKEN: "kv-admin",
    });

    // Acquire lock with short TTL
    const lock1 = await broker.post(
      "/kv-set",
      { key: "lock:db-migrate", value: "peer-1", owner_id: "peer-1", if_absent: true, ttl_ms: 160 },
      "kv-tok",
    );
    expect(lock1.status).toBe(200);
    expect(lock1.json.entry.version).toBe(1);

    // Contending peer blocked with 409
    const lock2 = await broker.post(
      "/kv-set",
      { key: "lock:db-migrate", value: "peer-2", owner_id: "peer-2", if_absent: true },
      "kv-tok",
    );
    expect(lock2.status).toBe(409);
    expect(lock2.json.conflict).toBe("exists");
    expect(lock2.json.current.owner_id).toBe("peer-1");

    // Wait for TTL expiry -> peer-2 acquires cleanly
    await Bun.sleep(220);
    const lock2After = await broker.post(
      "/kv-set",
      { key: "lock:db-migrate", value: "peer-2", owner_id: "peer-2", if_absent: true },
      "kv-tok",
    );
    expect(lock2After.status).toBe(200);
    expect(lock2After.json.entry.owner_id).toBe("peer-2");
    expect(lock2After.json.entry.version).toBe(1);

    // CAS expected_version mismatch -> 409, match -> 200 v2
    const casBad = await broker.post(
      "/kv-set",
      { key: "lock:db-migrate", value: "peer-2-v2", owner_id: "peer-2", expected_version: 99 },
      "kv-tok",
    );
    expect(casBad.status).toBe(409);
    expect(casBad.json.conflict).toBe("version_mismatch");

    const casOk = await broker.post(
      "/kv-set",
      { key: "lock:db-migrate", value: "peer-2-v2", owner_id: "peer-2", expected_version: 1 },
      "kv-tok",
    );
    expect(casOk.status).toBe(200);
    expect(casOk.json.entry.version).toBe(2);

    // Prefix listing
    await broker.post("/kv-set", { key: "cfg:mode", value: "turbo", owner_id: "peer-1" }, "kv-tok");
    const listLocks = await broker.post("/kv-list", { prefix: "lock:" }, "kv-tok");
    expect(listLocks.json.entries).toHaveLength(1);
    expect(listLocks.json.entries[0].key).toBe("lock:db-migrate");

    // Non-owner cannot delete (403)
    const delOther = await broker.post("/kv-delete", { key: "lock:db-migrate", owner_id: "peer-1" }, "kv-tok");
    expect(delOther.status).toBe(403);

    // Admin token CAN override delete (200)
    const delAdmin = await broker.post("/kv-delete", { key: "lock:db-migrate", owner_id: "admin-cli" }, "kv-admin");
    expect(delAdmin.status).toBe(200);
    expect(delAdmin.json.deleted).toBe(true);

    const getGone = await broker.post("/kv-get", { key: "lock:db-migrate" }, "kv-tok");
    expect(getGone.json.found).toBe(false);
  });

  test("MCP tools end-to-end across server.ts & codex-server.ts: pub/sub push & distributed blackboard lock", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "mcp-v05-tok" });

    const claude = new StdioMcpHarness("server.ts", {
      CLAUDE_PEERS_BROKER_URL: broker.base,
      CLAUDE_PEERS_TOKEN: "mcp-v05-tok",
      CLAUDE_PEERS_POLL_INTERVAL_MS: "500",
      CLAUDE_PEERS_MACHINE: "lab",
    });
    const codex = new StdioMcpHarness("codex-server.ts", {
      CLAUDE_PEERS_BROKER_URL: broker.base,
      CLAUDE_PEERS_TOKEN: "mcp-v05-tok",
      CLAUDE_PEERS_MACHINE: "lab",
    });

    await Promise.all([claude.initialize(), codex.initialize()]);
    await Promise.all([claude.waitRegistered(), codex.waitRegistered()]);

    // Subscribe claude to #deploy, publish from codex -> claude receives channel push!
    const sub = await claude.callTool("subscribe_channel", { channel: "deploy" });
    expect(sub.isError).not.toBe(true);
    expect(sub.content?.[0]?.text).toContain("#deploy");

    const pub = await codex.callTool("publish_channel", { channel: "deploy", message: "release train departing" });
    expect(pub.isError).not.toBe(true);
    expect(pub.content?.[0]?.text).toContain("#deploy");

    const notif = await claude.waitForNotification(
      "notifications/claude/channel",
      (p) => typeof p?.content === "string" && p.content.includes("release train departing"),
    );
    expect(notif.params.content).toContain("[#deploy]");

    // Distributed lock via blackboard_set(if_absent=true)
    const lockOk = await codex.callTool("blackboard_set", {
      key: "lock:prod",
      value: "codex-holder",
      if_absent: true,
      ttl_seconds: 60,
    });
    expect(lockOk.isError).not.toBe(true);
    expect(lockOk.content?.[0]?.text).toContain("lock:prod");

    const lockConflict = await claude.callTool("blackboard_set", {
      key: "lock:prod",
      value: "claude-holder",
      if_absent: true,
    });
    expect(lockConflict.isError).toBe(true);
    expect(lockConflict.content?.[0]?.text).toContain("409");

    const release = await codex.callTool("blackboard_delete", { key: "lock:prod" });
    expect(release.isError).not.toBe(true);

    const lockNow = await claude.callTool("blackboard_set", {
      key: "lock:prod",
      value: "claude-holder",
      if_absent: true,
    });
    expect(lockNow.isError).not.toBe(true);
  });

  test("dashboard-server proxies v0.5 SSE /api/events, threads, channels & KV without exposing broker token", async () => {
    const broker = await startIsolatedBroker({
      CLAUDE_PEERS_TOKEN: "dash-broker-secret",
      CLAUDE_PEERS_ADMIN_TOKEN: "dash-broker-admin",
    });
    const dash = await startIsolatedDashboard(broker.base, {
      CLAUDE_PEERS_TOKEN: "dash-broker-secret",
      CLAUDE_PEERS_ADMIN_TOKEN: "dash-broker-admin",
    });

    // Capabilities & static assets
    const caps = (await (await fetch(`${dash.base}/api/capabilities`)).json()) as any;
    expect(caps.supported).toBe(true);
    expect(caps.sse_events).toBe(true);

    const html = await (await fetch(`${dash.base}/`)).text();
    expect(html).toContain("MISSION CONTROL");
    expect(html).not.toContain("dash-broker-secret");

    // SSE proxy streams live broker events without browser needing token
    const sse = await openSseCollector(`${dash.base}/api/events`);
    expect(sse.res.status).toBe(200);
    await sse.waitFor((e) => e.event === "hello");

    // Register peer, publish channel, write KV via dashboard proxy
    const reg = await broker.post(
      "/register",
      { requested_id: "dash-peer-1", pid: process.pid, cwd: ROOT_DIR, git_root: ROOT_DIR, machine: "lab", nickname: "scout" },
      "dash-broker-secret",
    );
    expect(reg.status).toBe(200);
    const sub = await broker.post("/channel-subscribe", { id: "dash-peer-1", channel: "ops" }, "dash-broker-secret");
    expect(sub.status).toBe(200);

    const pubRes = await fetch(`${dash.base}/api/channel-publish`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel: "ops", text: "dashboard alert" }),
    });
    expect(pubRes.status).toBe(200);
    await sse.waitFor((e) => e.event === "channel.published" && e.data.data?.channel === "ops");

    const chans = (await (await fetch(`${dash.base}/api/channels`)).json()) as any;
    expect(chans.supported).toBe(true);
    expect(chans.channels.some((c: any) => c.channel === "ops")).toBe(true);

    // KV set + 409 lock conflict passthrough + list + delete
    const kvSet1 = await fetch(`${dash.base}/api/kv-set`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ key: "lock:ui", value: "held", if_absent: true, ttl_ms: 30000 }),
    });
    expect(kvSet1.status).toBe(200);

    const kvSet2 = await fetch(`${dash.base}/api/kv-set`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ key: "lock:ui", value: "steal", if_absent: true }),
    });
    expect(kvSet2.status).toBe(409);
    const kvConflict = (await kvSet2.json()) as any;
    expect(kvConflict.conflict).toBe("exists");

    const kvList = (await (await fetch(`${dash.base}/api/kv-list?prefix=lock:`)).json()) as any;
    expect(kvList.entries).toHaveLength(1);

    const kvDel = await fetch(`${dash.base}/api/kv-delete`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ key: "lock:ui" }),
    });
    expect(kvDel.status).toBe(200);

    // Send DM + inspect thread via /api/thread
    const dmRes = (await (
      await fetch(`${dash.base}/api/message`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: "dash-peer-1", message: "hello scout" }),
      })
    ).json()) as any;
    expect(dmRes.ok).toBe(true);
    const threadRes = (await (await fetch(`${dash.base}/api/thread?id=${dmRes.message_id}`)).json()) as any;
    expect(threadRes.supported).toBe(true);
    expect(threadRes.found).toBe(true);
    expect(threadRes.messages[0].text).toBe("hello scout");
  });

  test("dashboard-server degrades gracefully against pre-v0.5 legacy broker (SSE unsupported + 404 fallbacks)", async () => {
    const legacy = Bun.serve({
      port: 0,
      fetch(req) {
        const url = new URL(req.url);
        if (url.pathname === "/health") return Response.json({ ok: true, peers: 0, unread_messages: 0 });
        if (url.pathname === "/list-peers") return Response.json([]);
        if (req.method === "GET") return new Response("claude-peers broker (federated)", { status: 200 });
        return Response.json({ error: "not found" }, { status: 404 });
      },
    });
    cleanups.push(async () => legacy.stop(true));

    const dash = await startIsolatedDashboard(`http://127.0.0.1:${legacy.port}`);
    const sse = await openSseCollector(`${dash.base}/api/events`);
    const unsup = await sse.waitFor((e) => e.event === "unsupported");
    expect(unsup.data.supported).toBe(false);

    const chans = (await (await fetch(`${dash.base}/api/channels`)).json()) as any;
    expect(chans.supported).toBe(false);
    expect(chans.channels).toEqual([]);

    const kvs = (await (await fetch(`${dash.base}/api/kv-list`)).json()) as any;
    expect(kvs.supported).toBe(false);
    expect(kvs.entries).toEqual([]);

    const thread = (await (await fetch(`${dash.base}/api/thread?id=1`)).json()) as any;
    expect(thread.supported).toBe(false);
  });

  test("dashboard/app.js has zero raw HTML injection sinks", () => {
    const src = readFileSync(join(ROOT_DIR, "dashboard", "app.js"), "utf8");
    expect(src).not.toMatch(/\.innerHTML\b/);
    expect(src).not.toMatch(/\.outerHTML\b/);
    expect(src).not.toMatch(/\.insertAdjacentHTML\b/);
  });
});

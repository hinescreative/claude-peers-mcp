import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { isSafeDashboardPath, verifyAccessRequest } from "./dashboard-server.ts";
import { nodeMatchesMachine } from "./dashboard/app.js";
import { isRetryableDispatchError } from "./lead-wake-edge.ts";

const ROOT_DIR = resolve(import.meta.dir);

setDefaultTimeout(15_000);

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) {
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
    LEAD_WAKE_URL: "",
    OPENAI_API_KEY: "",
    ...extra,
  };
}

async function startIsolatedBroker(extraEnv: Record<string, string> = {}) {
  const dir = mkdtempSync(join(tmpdir(), "claude-peers-cto-"));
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
    } catch {
      // Waiting for broker startup
    }
    await Bun.sleep(25);
  }

  async function post(path: string, body: unknown, token?: string): Promise<{ status: number; json: any }> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (token) headers.Authorization = `Bearer ${token}`;
    const res = await fetch(`${base}${path}`, {
      method: "POST",
      headers,
      body: typeof body === "string" ? body : JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() };
  }

  return { dir, port, dbPath, base, proc, post };
}

class StdioMcpHarness {
  readonly proc: Bun.Subprocess<"pipe", "pipe", "pipe">;
  private readonly rpcMessages: Array<{ id?: number; method?: string; params?: any; result?: any; error?: any }> = [];
  private readonly stdoutPump: Promise<void>;
  private readonly stderrPump: Promise<void>;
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

    const decoder = new TextDecoder();
    this.stdoutPump = (async () => {
      const reader = proc.stdout.getReader();
      let buf = "";
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        const lines = buf.split("\n");
        buf = lines.pop() ?? "";
        for (const line of lines) {
          if (!line.trim()) continue;
          this.rpcMessages.push(JSON.parse(line));
        }
      }
    })();

    this.stderrPump = (async () => {
      const reader = proc.stderr.getReader();
      while (!(await reader.read()).done) {
        // drain
      }
    })();

    cleanups.push(async () => {
      try {
        proc.stdin.end();
      } catch {
        // Ignore already-closed stdin
      }
      if (proc.exitCode === null) {
        proc.kill();
      }
      await proc.exited;
      await Promise.all([this.stdoutPump, this.stderrPump]);
    });
  }

  private async sendRpc(msg: Record<string, unknown>) {
    this.proc.stdin.write(`${JSON.stringify(msg)}\n`);
    await this.proc.stdin.flush();
  }

  async initialize(): Promise<void> {
    await this.sendRpc({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-03-26",
        capabilities: {},
        clientInfo: { name: "cto-hardening-test", version: "1.0.0" },
      },
    });
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      if (this.rpcMessages.some((m) => m.id === 1)) break;
      await Bun.sleep(10);
    }
    expect(this.rpcMessages.some((m) => m.id === 1)).toBe(true);
    await this.sendRpc({ jsonrpc: "2.0", method: "notifications/initialized", params: {} });
  }

  async callTool(name: string, args: Record<string, unknown> = {}): Promise<any> {
    const id = ++this.rpcId;
    await this.sendRpc({
      jsonrpc: "2.0",
      id,
      method: "tools/call",
      params: { name, arguments: args },
    });
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const hit = this.rpcMessages.find((m) => m.id === id);
      if (hit) return hit.result;
      await Bun.sleep(10);
    }
    throw new Error(`Timed out waiting for MCP tool ${name}`);
  }

  async waitForNotification(
    method: string,
    predicate?: (params: any) => boolean,
    timeoutMs = 5000,
  ): Promise<{ method: string; params: any }> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const hit = this.rpcMessages.find(
        (m) => m.method === method && (!predicate || predicate(m.params)),
      );
      if (hit) return { method: hit.method!, params: hit.params };
      await Bun.sleep(15);
    }
    throw new Error(`Timed out waiting for notification ${method}`);
  }
}

describe("dashboard & auth hardening", () => {
  test("dashboard/app.js has zero innerHTML sinks", () => {
    const source = readFileSync(new URL("./dashboard/app.js", import.meta.url), "utf8");
    expect(source).not.toMatch(/\.innerHTML\b/);
  });

  test("dashboard-server rejects path traversal and checks tokens in constant time", async () => {
    expect(isSafeDashboardPath("/")).toBe(true);
    expect(isSafeDashboardPath("/app.js")).toBe(true);
    expect(isSafeDashboardPath("/../broker.ts")).toBe(false);
    expect(isSafeDashboardPath("/..\\broker.ts")).toBe(false);
    expect(isSafeDashboardPath("/../../etc/passwd")).toBe(false);

    const okBearer = await verifyAccessRequest(
      new Request("http://127.0.0.1:8799/", {
        headers: { Authorization: "Bearer dash-secret" },
      }),
      { dashboardToken: "dash-secret" },
    );
    expect(okBearer.ok).toBe(true);

    const okHeader = await verifyAccessRequest(
      new Request("http://127.0.0.1:8799/", {
        headers: { "X-Dashboard-Token": "dash-secret" },
      }),
      { dashboardToken: "dash-secret" },
    );
    expect(okHeader.ok).toBe(true);

    const denied = await verifyAccessRequest(
      new Request("http://127.0.0.1:8799/", {
        headers: { Authorization: "Bearer wrong-secret" },
      }),
      { dashboardToken: "dash-secret" },
    );
    expect(denied.ok).toBe(false);
    if (!denied.ok) expect(denied.status).toBe(401);
  });

  test("lead-wake-edge classifies transient T3 failures as retryable", () => {
    expect(isRetryableDispatchError("Mac T3 dispatch failed")).toBe(true);
    expect(isRetryableDispatchError("HTTP 502 at /api/orchestration/shell")).toBe(true);
    expect(isRetryableDispatchError("HTTP 429 at /api/auth/websocket-ticket")).toBe(true);
    expect(isRetryableDispatchError("WebSocket open timed out")).toBe(true);
    expect(isRetryableDispatchError("RPC orchestration.dispatchCommand timed out")).toBe(true);
    expect(isRetryableDispatchError("RPC connection closed")).toBe(true);
    expect(isRetryableDispatchError("no-route")).toBe(false);
    expect(isRetryableDispatchError("HTTP 400 at /api/bad")).toBe(false);
  });
});

describe("broker hardening & new protocol features", () => {
  test("admin token overrides lease fencing on metadata mutations while peer token is fenced", async () => {
    const broker = await startIsolatedBroker({
      CLAUDE_PEERS_TOKEN: "peer-token",
      CLAUDE_PEERS_ADMIN_TOKEN: "admin-token",
    });

    const reg = await broker.post(
      "/register",
      {
        requested_id: "leased-peer",
        instance_id: "inst-1",
        payload_version: 2,
        pid: process.pid,
        cwd: broker.dir,
        git_root: null,
        tty: null,
        machine: "remote-box",
        summary: "initial",
      },
      "peer-token",
    );
    expect(reg.status).toBe(200);
    expect(reg.json.role).toBe("owner");

    const peerFenced = await broker.post(
      "/set-summary",
      { id: "leased-peer", summary: "hijacked" },
      "peer-token",
    );
    expect(peerFenced.status).toBe(409);

    const adminSum = await broker.post(
      "/set-summary",
      { id: "leased-peer", summary: "updated-by-admin" },
      "admin-token",
    );
    expect(adminSum.status).toBe(200);

    const adminState = await broker.post(
      "/set-state",
      { id: "leased-peer", blocked_on: "review" },
      "admin-token",
    );
    expect(adminState.status).toBe(200);
    expect(adminState.json.ok).toBe(true);

    const list = await broker.post("/list-peers", { scope: "fleet", cwd: "/", git_root: null }, "peer-token");
    const row = (list.json as any[]).find((p) => p.id === "leased-peer");
    expect(row.summary).toBe("updated-by-admin");
    expect(row.blocked_on).toBe("review");
  });

  test("@nickname routing handles unique, ambiguous, and missing targets", async () => {
    const broker = await startIsolatedBroker();
    const sender = await broker.post("/register", {
      requested_id: "nick-sender",
      instance_id: "inst-s",
      payload_version: 2,
      pid: 1001,
      cwd: broker.dir,
      git_root: null,
      tty: null,
      machine: "box-a",
      summary: "sender",
      nickname: "sender-lead",
    });
    const target = await broker.post("/register", {
      requested_id: "nick-target-1",
      instance_id: "inst-t1",
      payload_version: 2,
      pid: 1002,
      cwd: broker.dir,
      git_root: null,
      tty: null,
      machine: "box-b",
      summary: "target",
      nickname: "repo-lead",
    });

    const sent = await broker.post("/send-message", {
      from_id: "nick-sender",
      to_id: "@repo-lead",
      text: "hello by nickname",
      instance_id: "inst-s",
      lease_id: sender.json.lease_id,
    });
    expect(sent.status).toBe(200);
    expect(sent.json.ok).toBe(true);
    expect(sent.json.resolved_to_id).toBe("nick-target-1");

    const claimed = await broker.post("/claim-messages", {
      id: "nick-target-1",
      instance_id: "inst-t1",
      lease_id: target.json.lease_id,
    });
    expect(claimed.json.messages).toHaveLength(1);
    expect(claimed.json.messages[0].text).toBe("hello by nickname");

    const missing = await broker.post("/send-message", {
      from_id: "nick-sender",
      to_id: "@does-not-exist",
      text: "nope",
      instance_id: "inst-s",
      lease_id: sender.json.lease_id,
    });
    expect(missing.status).toBe(404);

    await broker.post("/register", {
      requested_id: "nick-target-2",
      instance_id: "inst-t2",
      payload_version: 2,
      pid: 1003,
      cwd: broker.dir,
      git_root: null,
      tty: null,
      machine: "box-c",
      summary: "dup",
      nickname: "repo-lead",
    });
    const ambiguous = await broker.post("/send-message", {
      from_id: "nick-sender",
      to_id: "@repo-lead",
      text: "ambiguous",
      instance_id: "inst-s",
      lease_id: sender.json.lease_id,
    });
    expect(ambiguous.status).toBe(409);
  });

  test("long-poll /claim-messages wakes immediately on concurrent /send-message", async () => {
    const broker = await startIsolatedBroker();
    const sender = await broker.post("/register", {
      requested_id: "lp-sender",
      instance_id: "lp-s",
      payload_version: 2,
      pid: 2001,
      cwd: broker.dir,
      git_root: null,
      tty: null,
      machine: "box-a",
      summary: "sender",
    });
    const receiver = await broker.post("/register", {
      requested_id: "lp-receiver",
      instance_id: "lp-r",
      payload_version: 2,
      pid: 2002,
      cwd: broker.dir,
      git_root: null,
      tty: null,
      machine: "box-b",
      summary: "receiver",
    });

    const started = Date.now();
    const claimPromise = broker.post("/claim-messages", {
      id: "lp-receiver",
      instance_id: "lp-r",
      lease_id: receiver.json.lease_id,
      wait_ms: 5000,
    });

    await Bun.sleep(60);
    await broker.post("/send-message", {
      from_id: "lp-sender",
      to_id: "lp-receiver",
      text: "wake now",
      instance_id: "lp-s",
      lease_id: sender.json.lease_id,
    });

    const claimed = await claimPromise;
    const elapsed = Date.now() - started;
    expect(elapsed).toBeLessThan(1500);
    expect(claimed.status).toBe(200);
    expect(claimed.json.messages).toHaveLength(1);
    expect(claimed.json.messages[0].text).toBe("wake now");
  });

  test("message-status lifecycle, sender snapshots after unregister, and stale mail preservation", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_VISIBILITY_TIMEOUT_MS: "200" });
    const sender = await broker.post("/register", {
      requested_id: "snap-sender",
      instance_id: "snap-s",
      payload_version: 2,
      pid: 3001,
      cwd: "/repo/alpha",
      git_root: "/repo/alpha",
      tty: null,
      machine: "alpha-host",
      nickname: "alpha-nick",
      summary: "alpha working on feature",
    });
    const receiver = await broker.post("/register", {
      requested_id: "snap-receiver",
      instance_id: "snap-r",
      payload_version: 2,
      pid: 3002,
      cwd: "/repo/beta",
      git_root: "/repo/beta",
      tty: null,
      machine: "beta-host",
      summary: "beta",
    });

    const sent = await broker.post("/send-message", {
      from_id: "snap-sender",
      to_id: "snap-receiver",
      text: "question",
      kind: "request",
      instance_id: "snap-s",
      lease_id: sender.json.lease_id,
    });
    const msgId = sent.json.message_id as number;

    // Sender unregisters AND receiver goes stale in SQLite
    await broker.post("/unregister", {
      id: "snap-sender",
      instance_id: "snap-s",
      lease_id: sender.json.lease_id,
    });
    const db = new Database(broker.dbPath);
    db.run("UPDATE peers SET last_seen = ? WHERE id = ?", ["2000-01-01T00:00:00.000Z", "snap-receiver"]);
    db.close();

    // Trigger stale sweep via /list-peers; receiver row is removed, but mail MUST survive
    await broker.post("/list-peers", { scope: "fleet", cwd: "/", git_root: null });
    const queuedStatus = await broker.post("/message-status", { id: msgId });
    expect(queuedStatus.json.found).toBe(true);
    expect(queuedStatus.json.state).toBe("queued");

    // Re-register receiver and claim: sender snapshot must still be intact
    const reReg = await broker.post("/register", {
      requested_id: "snap-receiver",
      instance_id: "snap-r",
      payload_version: 2,
      pid: 3002,
      cwd: "/repo/beta",
      git_root: "/repo/beta",
      tty: null,
      machine: "beta-host",
      summary: "beta",
    });
    const claimed = await broker.post("/claim-messages", {
      id: "snap-receiver",
      instance_id: "snap-r",
      lease_id: reReg.json.lease_id,
    });
    expect(claimed.json.messages).toHaveLength(1);
    expect(claimed.json.messages[0].from_nickname).toBe("alpha-nick");
    expect(claimed.json.messages[0].from_machine).toBe("alpha-host");
    expect(claimed.json.messages[0].from_cwd).toBe("/repo/alpha");
    expect(claimed.json.messages[0].from_summary).toBe("alpha working on feature");

    const claimedStatus = await broker.post("/message-status", { id: msgId });
    expect(claimedStatus.json.state).toBe("claimed");

    const acked = await broker.post("/ack-messages", {
      id: "snap-receiver",
      instance_id: "snap-r",
      lease_id: reReg.json.lease_id,
      message_ids: [msgId],
    });
    expect(acked.json.acked_ids).toEqual([msgId]);

    await broker.post("/send-message", {
      from_id: "snap-receiver",
      to_id: "snap-sender",
      text: "here is the answer",
      kind: "reply",
      reply_to_id: msgId,
      instance_id: "snap-r",
      lease_id: reReg.json.lease_id,
    });

    const deliveredStatus = await broker.post("/message-status", { id: msgId });
    expect(deliveredStatus.json.state).toBe("delivered");
    expect(deliveredStatus.json.replies).toHaveLength(1);
    expect(deliveredStatus.json.replies[0].text).toBe("here is the answer");
  });

  test("dead-letter threshold caps poison-pill redelivery", async () => {
    const broker = await startIsolatedBroker({
      CLAUDE_PEERS_VISIBILITY_TIMEOUT_MS: "60",
      CLAUDE_PEERS_MAX_DELIVERY_ATTEMPTS: "2",
    });
    const sender = await broker.post("/register", {
      requested_id: "dl-sender",
      instance_id: "dl-s",
      payload_version: 2,
      pid: 4001,
      cwd: broker.dir,
      git_root: null,
      tty: null,
      machine: "box-a",
      summary: "sender",
    });
    const receiver = await broker.post("/register", {
      requested_id: "dl-receiver",
      instance_id: "dl-r",
      payload_version: 2,
      pid: 4002,
      cwd: broker.dir,
      git_root: null,
      tty: null,
      machine: "box-b",
      summary: "receiver",
    });

    const sent = await broker.post("/send-message", {
      from_id: "dl-sender",
      to_id: "dl-receiver",
      text: "poison",
      instance_id: "dl-s",
      lease_id: sender.json.lease_id,
    });
    const msgId = sent.json.message_id as number;
    const claimBody = { id: "dl-receiver", instance_id: "dl-r", lease_id: receiver.json.lease_id };

    expect((await broker.post("/claim-messages", claimBody)).json.messages).toHaveLength(1);
    await Bun.sleep(90);
    expect((await broker.post("/claim-messages", claimBody)).json.messages).toHaveLength(1);
    await Bun.sleep(90);
    expect((await broker.post("/claim-messages", claimBody)).json.messages).toHaveLength(0);

    const status = await broker.post("/message-status", { id: msgId });
    expect(status.json.state).toBe("dead_lettered");
    expect(status.json.delivery_attempts).toBe(2);
  });

  test("broker returns 400 on invalid JSON and 413 on oversized request body", async () => {
    const broker = await startIsolatedBroker();
    const badJson = await broker.post("/list-peers", "{not valid json");
    expect(badJson.status).toBe(400);

    const huge = JSON.stringify({ scope: "fleet", cwd: "/", git_root: null, pad: "x".repeat(300 * 1024) });
    const tooBig = await broker.post("/list-peers", huge);
    expect(tooBig.status).toBe(413);
  });
});

describe("edge and codex v2 upgrades", () => {
  test("grok-edge /health hides internal broker URL and re-registers after broker purge", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "fleet-tok" });
    const edgePort = freePort();
    const edgeProc = Bun.spawn(["bun", "grok-edge.ts"], {
      cwd: ROOT_DIR,
      env: cleanEnv({
        CLAUDE_PEERS_BROKER_URL: broker.base,
        CLAUDE_PEERS_TOKEN: "fleet-tok",
        GROK_MCP_TOKEN: "pub-tok",
        GROK_PEER_ID: "grok-cto-test",
        GROK_EDGE_HOST: "127.0.0.1",
        GROK_EDGE_PORT: String(edgePort),
        GROK_EDGE_HEARTBEAT_INTERVAL_MS: "80",
      }),
      stdout: "ignore",
      stderr: "pipe",
    });
    cleanups.push(async () => {
      edgeProc.kill();
      await edgeProc.exited;
    });

    let healthJson: any = null;
    for (let i = 0; i < 60; i++) {
      try {
        const res = await fetch(`http://127.0.0.1:${edgePort}/health`);
        if (res.ok) {
          healthJson = await res.json();
          break;
        }
      } catch {
        // Wait for edge startup
      }
      await Bun.sleep(30);
    }
    expect(healthJson).toBeTruthy();
    expect(healthJson.broker).toBeUndefined();
    expect(healthJson.peer_id).toBe("grok-cto-test");

    // Simulate broker losing grok-edge peer row (e.g. broker restart/DB purge)
    const db = new Database(broker.dbPath);
    db.run("DELETE FROM peer_leases WHERE peer_id = ?", ["grok-cto-test"]);
    db.run("DELETE FROM peers WHERE id = ?", ["grok-cto-test"]);
    db.close();

    let recovered = false;
    for (let i = 0; i < 40; i++) {
      const list = await broker.post("/list-peers", { scope: "fleet", cwd: "/", git_root: null }, "fleet-tok");
      if ((list.json as any[]).some((p) => p.id === "grok-cto-test")) {
        recovered = true;
        break;
      }
      await Bun.sleep(50);
    }
    expect(recovered).toBe(true);
  });

  test("sibling codex-server instances register with distinct v2 leases and support set_state & ack_message", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "codex-tok" });
    const c1 = new StdioMcpHarness("codex-server.ts", {
      CLAUDE_PEERS_BROKER_URL: broker.base,
      CLAUDE_PEERS_TOKEN: "codex-tok",
      CLAUDE_PEERS_MACHINE: "win-box",
      CLAUDE_PEERS_REGISTER_RETRY_MS: "50",
    });
    const c2 = new StdioMcpHarness("codex-server.ts", {
      CLAUDE_PEERS_BROKER_URL: broker.base,
      CLAUDE_PEERS_TOKEN: "codex-tok",
      CLAUDE_PEERS_MACHINE: "win-box",
      CLAUDE_PEERS_REGISTER_RETRY_MS: "50",
    });

    await Promise.all([c1.initialize(), c2.initialize()]);

    let status1: any;
    let status2: any;
    for (let i = 0; i < 60; i++) {
      status1 = JSON.parse((await c1.callTool("peer_status")).content[0].text);
      status2 = JSON.parse((await c2.callTool("peer_status")).content[0].text);
      if (status1.role === "owner" && status2.role === "owner") break;
      await Bun.sleep(50);
    }
    expect(status1.role).toBe("owner");
    expect(status2.role).toBe("owner");
    expect(status1.id).not.toBe(status2.id);

    const stateRes = await c1.callTool("set_state", { blocked_on: "ci" });
    expect(stateRes.isError).not.toBe(true);

    const sendRes = await c1.callTool("send_message", { to_id: status2.id, message: "ping codex sibling" });
    expect(sendRes.content?.[0]?.text ?? "").toContain("Message ID:");

    const checked = await c2.callTool("check_messages");
    const checkText = checked.content[0].text as string;
    expect(checkText).toContain("ping codex sibling");
    const match = checkText.match(/Message ID (\d+)/);
    expect(match).toBeTruthy();
    const msgId = Number(match![1]);

    const acked = await c2.callTool("ack_message", { message_id: msgId });
    expect(acked.content[0].text).toContain("Acknowledged 1");

    const msgStatus = JSON.parse((await c1.callTool("message_status", { message_id: msgId })).content[0].text);
    expect(msgStatus.state).toBe("delivered");
  });
});

describe("Wave 2 v0.4.0 features", () => {
  test("/thread returns full ordered reply chain and /wait-for-reply wakes immediately on concurrent reply", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "w2-tok" });
    const a = await broker.post(
      "/register",
      {
        requested_id: "thread-a",
        instance_id: "th-a",
        payload_version: 2,
        pid: 5001,
        cwd: "/repo/a",
        git_root: "/repo/a",
        tty: "/dev/pts/1",
        machine: "box-a",
        nickname: "alice",
        summary: "thread root author",
      },
      "w2-tok",
    );
    const b = await broker.post(
      "/register",
      {
        requested_id: "thread-b",
        instance_id: "th-b",
        payload_version: 2,
        pid: 5002,
        cwd: "/repo/b",
        git_root: "/repo/b",
        tty: "/dev/pts/2",
        machine: "box-b",
        nickname: "bob",
        summary: "thread responder",
      },
      "w2-tok",
    );

    const m1 = (
      await broker.post(
        "/send-message",
        {
          from_id: "thread-a",
          to_id: "thread-b",
          text: "root question",
          kind: "request",
          instance_id: "th-a",
          lease_id: a.json.lease_id,
        },
        "w2-tok",
      )
    ).json.message_id as number;

    const m2 = (
      await broker.post(
        "/send-message",
        {
          from_id: "thread-b",
          to_id: "thread-a",
          text: "first answer",
          kind: "reply",
          reply_to_id: m1,
          instance_id: "th-b",
          lease_id: b.json.lease_id,
        },
        "w2-tok",
      )
    ).json.message_id as number;

    const m3Res = await broker.post(
      "/send-message",
      {
        from_id: "thread-b",
        to_id: "thread-a",
        text: "follow-up detail",
        kind: "reply",
        reply_to_id: m1,
        instance_id: "th-b",
        lease_id: b.json.lease_id,
      },
      "w2-tok",
    );
    expect(m3Res.status).toBe(200);
    const m3 = m3Res.json.message_id as number;

    const missingThread = await broker.post("/thread", { message_id: 999999 }, "w2-tok");
    expect(missingThread.status).toBe(200);
    expect(missingThread.json.found).toBe(false);

    const fullThread = await broker.post("/thread", { message_id: m3 }, "w2-tok");
    expect(fullThread.status).toBe(200);
    expect(fullThread.json.found).toBe(true);
    expect(fullThread.json.root_id).toBe(m1);
    expect(fullThread.json.messages.map((m: any) => m.id)).toEqual([m1, m2, m3]);
    expect(fullThread.json.messages.map((m: any) => m.text)).toEqual([
      "root question",
      "first answer",
      "follow-up detail",
    ]);

    const timedOut = await broker.post("/wait-for-reply", { message_id: m3, wait_ms: 120 }, "w2-tok");
    expect(timedOut.status).toBe(200);
    expect(timedOut.json.found).toBe(true);
    expect(timedOut.json.replied).toBe(false);
    expect(timedOut.json.replies).toEqual([]);

    const m4 = (
      await broker.post(
        "/send-message",
        {
          from_id: "thread-a",
          to_id: "thread-b",
          text: "async ping",
          kind: "request",
          instance_id: "th-a",
          lease_id: a.json.lease_id,
        },
        "w2-tok",
      )
    ).json.message_id as number;

    const started = Date.now();
    const waitPromise = broker.post("/wait-for-reply", { message_id: m4, wait_ms: 4000 }, "w2-tok");
    await Bun.sleep(80);
    await broker.post(
      "/send-message",
      {
        from_id: "thread-b",
        to_id: "thread-a",
        text: "woke you up",
        kind: "reply",
        reply_to_id: m4,
        instance_id: "th-b",
        lease_id: b.json.lease_id,
      },
      "w2-tok",
    );

    const woken = await waitPromise;
    expect(Date.now() - started).toBeLessThan(1500);
    expect(woken.status).toBe(200);
    expect(woken.json.found).toBe(true);
    expect(woken.json.replied).toBe(true);
    expect(woken.json.replies).toHaveLength(1);
    expect(woken.json.replies[0].text).toBe("woke you up");
  });

  test("/broadcast filters by scope, runtime, and active_only while excluding sender", async () => {
    const broker = await startIsolatedBroker();
    const registerPeer = (payload: Record<string, unknown>) => broker.post("/register", payload);

    const sender = await registerPeer({
      requested_id: "bc-sender",
      instance_id: "bc-s",
      payload_version: 2,
      pid: 5101,
      cwd: "/work/app",
      git_root: "/work",
      tty: "/dev/pts/1",
      machine: "host-a",
      runtime: "claude",
      summary: "coordinating work",
    });
    const sameRepoClaude = await registerPeer({
      requested_id: "bc-repo-claude",
      instance_id: "bc-rc",
      payload_version: 2,
      pid: 5102,
      cwd: "/work/api",
      git_root: "/work",
      tty: "/dev/pts/2",
      machine: "host-a",
      runtime: "claude",
      summary: "api server",
    });
    const sameDirCodex = await registerPeer({
      requested_id: "bc-dir-codex",
      instance_id: "bc-dc",
      payload_version: 2,
      pid: 5103,
      cwd: "/work/app",
      git_root: "/work",
      tty: "/dev/pts/3",
      machine: "host-b",
      runtime: "codex",
      summary: "codex helper",
    });
    const idleZombie = await registerPeer({
      requested_id: "bc-zombie",
      instance_id: "bc-z",
      payload_version: 2,
      pid: 5104,
      cwd: "/other",
      git_root: "/other",
      tty: null,
      machine: "host-b",
      runtime: "claude",
      summary: "Idle, awaiting directive",
    });

    const fleetActive = await broker.post("/broadcast", {
      from_id: "bc-sender",
      scope: "fleet",
      text: "fleet active ping",
      instance_id: "bc-s",
      lease_id: sender.json.lease_id,
    });
    expect(fleetActive.status).toBe(200);
    expect(fleetActive.json.sent_count).toBe(2);
    expect(fleetActive.json.recipients.map((r: any) => r.to_id).sort()).toEqual([
      "bc-dir-codex",
      "bc-repo-claude",
    ]);

    const machineCodex = await broker.post("/broadcast", {
      from_id: "bc-sender",
      scope: "fleet",
      runtime: "codex",
      text: "codex only ping",
      instance_id: "bc-s",
      lease_id: sender.json.lease_id,
    });
    expect(machineCodex.json.sent_count).toBe(1);
    expect(machineCodex.json.recipients[0].to_id).toBe("bc-dir-codex");

    const dirOnly = await broker.post("/broadcast", {
      from_id: "bc-sender",
      scope: "directory",
      cwd: "/work/app",
      text: "same dir ping",
      instance_id: "bc-s",
      lease_id: sender.json.lease_id,
    });
    expect(dirOnly.json.sent_count).toBe(1);
    expect(dirOnly.json.recipients[0].to_id).toBe("bc-dir-codex");

    const repoOnly = await broker.post("/broadcast", {
      from_id: "bc-sender",
      scope: "repo",
      cwd: "/work/app",
      git_root: "/work",
      text: "same repo ping",
      instance_id: "bc-s",
      lease_id: sender.json.lease_id,
    });
    expect(repoOnly.json.sent_count).toBe(2);

    const machineOnly = await broker.post("/broadcast", {
      from_id: "bc-sender",
      scope: "machine",
      machine: "host-a",
      text: "host-a only",
      instance_id: "bc-s",
      lease_id: sender.json.lease_id,
    });
    expect(machineOnly.json.sent_count).toBe(1);
    expect(machineOnly.json.recipients[0].to_id).toBe("bc-repo-claude");

    const includeIdle = await broker.post("/broadcast", {
      from_id: "bc-sender",
      scope: "fleet",
      active_only: false,
      text: "wake everyone",
      instance_id: "bc-s",
      lease_id: sender.json.lease_id,
    });
    expect(includeIdle.json.sent_count).toBe(3);

    const zombieClaim = await broker.post("/claim-messages", {
      id: "bc-zombie",
      instance_id: "bc-z",
      lease_id: idleZombie.json.lease_id,
    });
    expect(zombieClaim.json.messages).toHaveLength(1);
    expect(zombieClaim.json.messages[0].text).toBe("wake everyone");

    const claudeClaim = await broker.post("/claim-messages", {
      id: "bc-repo-claude",
      instance_id: "bc-rc",
      lease_id: sameRepoClaude.json.lease_id,
    });
    expect(claudeClaim.json.messages.length).toBeGreaterThanOrEqual(3);
  });

  test("/dead-letters enforces admin token and supports list, replay, and discard", async () => {
    const broker = await startIsolatedBroker({
      CLAUDE_PEERS_TOKEN: "peer-tok",
      CLAUDE_PEERS_ADMIN_TOKEN: "admin-tok",
      CLAUDE_PEERS_VISIBILITY_TIMEOUT_MS: "60",
      CLAUDE_PEERS_MAX_DELIVERY_ATTEMPTS: "2",
    });

    const s = await broker.post(
      "/register",
      {
        requested_id: "dlq-s",
        instance_id: "dlq-inst-s",
        payload_version: 2,
        pid: 5201,
        cwd: broker.dir,
        git_root: null,
        tty: "/dev/pts/1",
        machine: "box-a",
        summary: "sender",
      },
      "peer-tok",
    );
    const r = await broker.post(
      "/register",
      {
        requested_id: "dlq-r",
        instance_id: "dlq-inst-r",
        payload_version: 2,
        pid: 5202,
        cwd: broker.dir,
        git_root: null,
        tty: "/dev/pts/2",
        machine: "box-b",
        summary: "receiver",
      },
      "peer-tok",
    );

    const m1 = (
      await broker.post(
        "/send-message",
        {
          from_id: "dlq-s",
          to_id: "dlq-r",
          text: "poison-1",
          instance_id: "dlq-inst-s",
          lease_id: s.json.lease_id,
        },
        "peer-tok",
      )
    ).json.message_id as number;
    const m2 = (
      await broker.post(
        "/send-message",
        {
          from_id: "dlq-s",
          to_id: "dlq-r",
          text: "poison-2",
          instance_id: "dlq-inst-s",
          lease_id: s.json.lease_id,
        },
        "peer-tok",
      )
    ).json.message_id as number;

    const claimBody = { id: "dlq-r", instance_id: "dlq-inst-r", lease_id: r.json.lease_id };
    expect((await broker.post("/claim-messages", claimBody, "peer-tok")).json.messages).toHaveLength(2);
    await Bun.sleep(90);
    expect((await broker.post("/claim-messages", claimBody, "peer-tok")).json.messages).toHaveLength(2);
    await Bun.sleep(90);
    expect((await broker.post("/claim-messages", claimBody, "peer-tok")).json.messages).toHaveLength(0);

    const nonAdmin = await broker.post("/dead-letters", { action: "list" }, "peer-tok");
    expect(nonAdmin.status).toBe(403);

    const listed = await broker.post("/dead-letters", { action: "list" }, "admin-tok");
    expect(listed.status).toBe(200);
    expect(listed.json.ok).toBe(true);
    expect(listed.json.messages).toHaveLength(2);

    const replayed = await broker.post(
      "/dead-letters",
      { action: "replay", message_ids: [m1] },
      "admin-tok",
    );
    expect(replayed.status).toBe(200);
    expect(replayed.json.replayed).toBe(1);
    expect(replayed.json.replayed_ids).toEqual([m1]);

    const reclaimed = await broker.post("/claim-messages", claimBody, "peer-tok");
    expect(reclaimed.json.messages).toHaveLength(1);
    expect(reclaimed.json.messages[0].id).toBe(m1);

    const acked = await broker.post(
      "/ack-messages",
      { ...claimBody, message_ids: [m1] },
      "peer-tok",
    );
    expect(acked.status).toBe(200);
    expect(acked.json.acked_ids).toEqual([m1]);

    const discarded = await broker.post(
      "/dead-letters",
      { action: "discard", message_ids: [m2] },
      "admin-tok",
    );
    expect(discarded.status).toBe(200);
    expect(discarded.json.discarded).toBe(1);

    const afterDiscard = await broker.post("/dead-letters", { action: "list" }, "admin-tok");
    expect(afterDiscard.json.messages).toHaveLength(0);
  });

  test("GET /metrics requires auth when configured and /recent-messages filters summaries", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "metrics-tok" });

    const unauth = await fetch(`${broker.base}/metrics`);
    expect(unauth.status).toBe(401);

    const p1 = await broker.post(
      "/register",
      {
        requested_id: "met-1",
        instance_id: "met-i1",
        payload_version: 2,
        pid: 5301,
        cwd: broker.dir,
        git_root: null,
        tty: "/dev/pts/1",
        machine: "box-a",
        summary: "p1",
      },
      "metrics-tok",
    );
    const p2 = await broker.post(
      "/register",
      {
        requested_id: "met-2",
        instance_id: "met-i2",
        payload_version: 2,
        pid: 5302,
        cwd: broker.dir,
        git_root: null,
        tty: "/dev/pts/2",
        machine: "box-b",
        summary: "p2",
      },
      "metrics-tok",
    );

    const sent = await broker.post(
      "/send-message",
      {
        from_id: "met-1",
        to_id: "met-2",
        text: "hello recent feed",
        instance_id: "met-i1",
        lease_id: p1.json.lease_id,
      },
      "metrics-tok",
    );
    const msgId = sent.json.message_id as number;

    const unreadRecent = await broker.post(
      "/recent-messages",
      { peer_id: "met-2", unread_only: true },
      "metrics-tok",
    );
    expect(unreadRecent.status).toBe(200);
    expect(unreadRecent.json.messages).toHaveLength(1);
    expect(unreadRecent.json.messages[0].text_preview).toBe("hello recent feed");
    expect(unreadRecent.json.messages[0].delivered).toBe(false);

    await broker.post(
      "/claim-messages",
      { id: "met-2", instance_id: "met-i2", lease_id: p2.json.lease_id },
      "metrics-tok",
    );
    const ackRes = await broker.post(
      "/ack-messages",
      { id: "met-2", instance_id: "met-i2", lease_id: p2.json.lease_id, message_ids: [msgId] },
      "metrics-tok",
    );
    expect(ackRes.status).toBe(200);
    expect(ackRes.json.acked_ids).toEqual([msgId]);

    const afterAckUnread = await broker.post(
      "/recent-messages",
      { peer_id: "met-2", unread_only: true },
      "metrics-tok",
    );
    expect(afterAckUnread.json.messages).toHaveLength(0);

    const metRes = await fetch(`${broker.base}/metrics`, {
      headers: { Authorization: "Bearer metrics-tok" },
    });
    expect(metRes.status).toBe(200);
    const met = (await metRes.json()) as any;
    expect(met.version).toBe("0.5.0");
    expect(met.peers).toBe(2);
    expect(met.active_leases).toBe(2);
    expect(met.unread_messages).toBe(0);
    expect(met.total_messages).toBe(1);
    expect(met.db_size_bytes).toBeGreaterThan(0);
    expect(met.counters.sent).toBe(1);
    expect(met.counters.claimed).toBe(1);
    expect(met.counters.acked).toBe(1);
    expect(met.waiters).toEqual({ message_waiters: 0, reply_waiters: 0 });
  });

  test("dashboard nodeMatchesMachine dynamically matches hostName and short dnsName labels", () => {
    expect(
      nodeMatchesMachine(
        { hostName: "DEV-WORKSTATION", dnsName: "dev-workstation.tail1234.ts.net." },
        "dev-workstation",
      ),
    ).toBe(true);
    expect(
      nodeMatchesMachine(
        { hostName: "other-alias", dnsName: "my-laptop.tail9876.ts.net" },
        "MY-LAPTOP",
      ),
    ).toBe(true);
    expect(
      nodeMatchesMachine({ hostName: "box-one", dnsName: "box-one.tail.ts.net" }, "box-two"),
    ).toBe(false);
    expect(nodeMatchesMachine(null, "box-one")).toBe(false);
    expect(nodeMatchesMachine({ hostName: "box-one" }, "")).toBe(false);
  });

  test("server.ts auto-negotiated long-poll wakes immediately and v2 MCP tools work end-to-end", async () => {
    const broker = await startIsolatedBroker({ CLAUDE_PEERS_TOKEN: "e2e-tok" });
    const s1 = new StdioMcpHarness("server.ts", {
      CLAUDE_PEERS_BROKER_URL: broker.base,
      CLAUDE_PEERS_TOKEN: "e2e-tok",
      CLAUDE_PEERS_MACHINE: "lp-claude-box",
      CLAUDE_PEERS_POLL_INTERVAL_MS: "60000",
      CLAUDE_PEERS_LONG_POLL_MS: "5000",
      CLAUDE_PEERS_DISABLE_CHANNEL: "0",
      CLAUDE_PEERS_REGISTER_RETRY_MS: "50",
    });
    const c1 = new StdioMcpHarness("codex-server.ts", {
      CLAUDE_PEERS_BROKER_URL: broker.base,
      CLAUDE_PEERS_TOKEN: "e2e-tok",
      CLAUDE_PEERS_MACHINE: "lp-codex-box",
      CLAUDE_PEERS_REGISTER_RETRY_MS: "50",
    });

    await Promise.all([s1.initialize(), c1.initialize()]);

    let s1Status: any;
    let c1Status: any;
    for (let i = 0; i < 60; i++) {
      s1Status = JSON.parse((await s1.callTool("peer_status")).content[0].text);
      c1Status = JSON.parse((await c1.callTool("peer_status")).content[0].text);
      const metRes = await fetch(`${broker.base}/metrics`, {
        headers: { Authorization: "Bearer e2e-tok" },
      });
      const met = (await metRes.json()) as any;
      if (s1Status.role === "owner" && c1Status.role === "owner" && met.waiters.message_waiters >= 1) {
        break;
      }
      await Bun.sleep(50);
    }
    expect(s1Status.role).toBe("owner");
    expect(c1Status.role).toBe("owner");

    // 1. Instant long-poll wakeup despite 60s POLL_INTERVAL_MS
    const lpStarted = Date.now();
    await c1.callTool("send_message", { to_id: s1Status.id, message: "instant-lp-ping" });
    const lpNotif = await s1.waitForNotification(
      "notifications/claude/channel",
      (p) => p?.content === "instant-lp-ping",
      2500,
    );
    expect(Date.now() - lpStarted).toBeLessThan(1500);
    const lpMsgId = Number(lpNotif.params.meta.message_id);
    await s1.callTool("ack_message", { message_ids: [lpMsgId] });

    // 2. broadcast MCP tool -> wait_for_reply concurrent waiter -> get_thread
    await s1.callTool("set_summary", { summary: "active claude peer under test" });
    const bcRes = await c1.callTool("broadcast", {
      scope: "fleet",
      message: "fleet heads up",
      kind: "request",
    });
    expect(bcRes.isError).not.toBe(true);
    expect(bcRes.content[0].text).toContain("Broadcast sent to 1 peer(s)");

    const bcNotif = await s1.waitForNotification(
      "notifications/claude/channel",
      (p) => p?.content === "fleet heads up",
      2500,
    );
    const bcMsgId = Number(bcNotif.params.meta.message_id);
    await s1.callTool("ack_message", { message_ids: [bcMsgId] });

    const waitStarted = Date.now();
    const waitPromise = c1.callTool("wait_for_reply", { message_id: bcMsgId, timeout_ms: 4000 });
    for (let i = 0; i < 40; i++) {
      const met = (await (
        await fetch(`${broker.base}/metrics`, { headers: { Authorization: "Bearer e2e-tok" } })
      ).json()) as any;
      if (met.waiters.reply_waiters >= 1) break;
      await Bun.sleep(25);
    }

    const replySend = await s1.callTool("send_message", {
      to_id: c1Status.id,
      message: "copy from claude",
      kind: "reply",
      reply_to_id: bcMsgId,
    });
    expect(replySend.content?.[0]?.text ?? "").toContain("Message ID:");

    const waitToolRes = await waitPromise;
    expect(Date.now() - waitStarted).toBeLessThan(2000);
    const waitParsed = JSON.parse(waitToolRes.content[0].text);
    expect(waitParsed.found).toBe(true);
    expect(waitParsed.replied).toBe(true);
    expect(waitParsed.replies).toHaveLength(1);
    expect(waitParsed.replies[0].text).toBe("copy from claude");

    const threadToolRes = await s1.callTool("get_thread", { message_id: bcMsgId });
    expect(threadToolRes.isError).not.toBe(true);
    expect(threadToolRes.content[0].text).toContain("fleet heads up");
    expect(threadToolRes.content[0].text).toContain("copy from claude");
  });
});

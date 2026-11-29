import { afterAll, beforeAll, describe, expect, test } from "bun:test";

const probe = Bun.serve({
  port: 0,
  fetch() {
    return new Response("");
  },
});
const PORT = probe.port;
probe.stop(true);

const DB = `/tmp/claude-peers-delivery-${process.pid}.db`;
const BASE = `http://127.0.0.1:${PORT}`;
const VISIBILITY_TIMEOUT_MS = 100;
const LEASE_TTL_MS = 2_000;

let broker: ReturnType<typeof Bun.spawn> | null = null;

type JsonObject = Record<string, unknown>;

async function post(path: string, body: JsonObject) {
  const response = await fetch(BASE + path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  return {
    status: response.status,
    json: (await response.json()) as JsonObject,
  };
}

async function waitForHealth() {
  for (let attempt = 0; attempt < 80; attempt++) {
    try {
      const response = await fetch(BASE + "/health");
      if (response.ok) return;
    } catch {
      // Broker has not started listening yet.
    }
    await Bun.sleep(25);
  }
  throw new Error("isolated broker did not start");
}

function registration(requestedId: string, instanceId: string, pid: number) {
  return {
    payload_version: 2,
    requested_id: requestedId,
    instance_id: instanceId,
    pid,
    cwd: `/tmp/${requestedId}`,
    git_root: null,
    tty: null,
    machine: "delivery-protocol-testbox",
    summary: "delivery protocol integration test",
  };
}

async function listPeer(id: string) {
  const response = await post("/list-peers", {
    scope: "fleet",
    cwd: "/tmp",
    git_root: null,
  });
  expect(response.status).toBe(200);
  if (!Array.isArray(response.json)) return undefined;
  return response.json.find(
    (peer): peer is JsonObject =>
      typeof peer === "object" && peer !== null && peer.id === id,
  );
}

beforeAll(async () => {
  for (const suffix of ["", "-wal", "-shm"]) {
    try {
      await Bun.file(DB + suffix).delete();
    } catch {
      // No prior isolated database file.
    }
  }

  broker = Bun.spawn(["bun", process.env.BINDING_BROKER || "broker.ts"], {
    cwd: import.meta.dir,
    env: {
      ...process.env,
      CLAUDE_PEERS_PORT: String(PORT),
      CLAUDE_PEERS_DB: DB,
      CLAUDE_PEERS_TOKEN: "",
      CLAUDE_PEERS_TOKENS: "",
      CLAUDE_PEERS_TOKENS_FILE: "",
      CLAUDE_CODE_MESSAGING_SOCKET: "",
      CLAUDE_CODE_MESSAGING_TOKEN: "",
      CLAUDE_PEERS_REQUIRE_AUTH: "",
      CLAUDE_PEERS_LEASE_TTL_MS: String(LEASE_TTL_MS),
      CLAUDE_PEERS_VISIBILITY_TIMEOUT_MS: String(VISIBILITY_TIMEOUT_MS),
    },
    stdout: "ignore",
    stderr: "ignore",
  });

  await waitForHealth();
});

afterAll(async () => {
  broker?.kill();
  if (broker) await broker.exited;

  for (const suffix of ["", "-wal", "-shm"]) {
    try {
      await Bun.file(DB + suffix).delete();
    } catch {
      // Ignore already-removed SQLite artifacts.
    }
  }
});

describe("payload v2 runtime ownership", () => {
  test("the first instance keeps the base id and a duplicate owns a suffixed id", async () => {
    const first = await post(
      "/register",
      registration("lease-owner-test", "instance-first", 51001),
    );
    expect(first.status).toBe(200);
    expect(first.json.id).toBe("lease-owner-test");
    expect(first.json.role).toBe("owner");
    expect(typeof first.json.lease_id).toBe("string");
    expect((first.json.lease_id as string).length).toBeGreaterThan(0);
    expect(typeof first.json.lease_expires_at).toBe("string");

    await Bun.sleep(20);
    const renewed = await post(
      "/register",
      {
        ...registration("lease-owner-test", "instance-first", 51001),
        lease_id: first.json.lease_id,
      },
    );
    expect(renewed.status).toBe(200);
    expect(renewed.json.role).toBe("owner");
    expect(renewed.json.lease_id).toBe(first.json.lease_id);
    expect(
      Date.parse(renewed.json.lease_expires_at as string),
    ).toBeGreaterThan(Date.parse(first.json.lease_expires_at as string));

    const second = await post(
      "/register",
      registration("lease-owner-test", "instance-second", 51002),
    );
    expect(second.status).toBe(200);
    expect(second.json.id).toMatch(/^lease-owner-test-[0-9a-f]{4,8}$/);
    expect(second.json.role).toBe("owner");
    expect(typeof second.json.lease_id).toBe("string");
    expect(second.json.lease_id).not.toBe(first.json.lease_id);

    const visibleOwner = await listPeer("lease-owner-test");
    expect(visibleOwner?.pid).toBe(51001);
    expect(visibleOwner?.instance_id).toBe("instance-first");
    expect(visibleOwner?.instance_delivery).toBe(true);

    for (const leaseId of [undefined, "wrong-owner-lease"]) {
      const stolenRenewal = await post("/register", {
        ...registration("lease-owner-test", "instance-first", 51099),
        ...(leaseId ? { lease_id: leaseId } : {}),
      });
      expect(stolenRenewal.status).toBe(409);
      expect(stolenRenewal.json.lease_id).toBeUndefined();
    }
    expect(Object.hasOwn(visibleOwner ?? {}, "lease_id")).toBe(false);

    const standbyClaim = await post("/claim-messages", {
      id: "lease-owner-test",
      instance_id: "instance-second",
      lease_id: "not-an-owner-lease",
    });
    expect(standbyClaim.status).toBe(409);

    const leasedPoll = await post("/poll-messages", { id: "lease-owner-test" });
    expect(leasedPoll.status).toBe(409);

    const legacyTakeover = await post("/register", {
      ...registration("lease-owner-test", "ignored-by-v1", 51003),
      payload_version: 1,
    });
    expect(legacyTakeover.status).toBe(409);
    expect((await listPeer("lease-owner-test"))?.pid).toBe(51001);
  });

  test("payload v2 rejects an invalid instance id instead of silently becoming v1", async () => {
    const invalid = await post("/register", {
      ...registration("lease-invalid-instance", "valid-instance", 51501),
      instance_id: " contains whitespace ",
    });
    expect(invalid.status).toBe(400);
    expect(await listPeer("lease-invalid-instance")).toBeUndefined();
  });

  test("a stale lease cannot heartbeat or unregister the current owner", async () => {
    const owner = await post(
      "/register",
      registration("lease-fence-test", "instance-owner", 52001),
    );
    expect(owner.status).toBe(200);
    expect(owner.json.role).toBe("owner");

    const before = await listPeer("lease-fence-test");
    const beforeLastSeen = before?.last_seen;
    await Bun.sleep(20);

    const staleHeartbeat = await post("/heartbeat", {
      id: "lease-fence-test",
      instance_id: "stale-instance",
      lease_id: "stale-lease",
    });
    expect(staleHeartbeat.status).toBe(409);

    const afterHeartbeat = await listPeer("lease-fence-test");
    expect(afterHeartbeat?.pid).toBe(52001);
    expect(afterHeartbeat?.last_seen).toBe(beforeLastSeen);

    const staleUnregister = await post("/unregister", {
      id: "lease-fence-test",
      instance_id: "stale-instance",
      lease_id: "stale-lease",
    });
    expect(staleUnregister.status).toBe(409);

    const afterUnregister = await listPeer("lease-fence-test");
    expect(afterUnregister?.pid).toBe(52001);
  });

  test("a second instance gets a suffix while the base is leased, then can take an expired base", async () => {
    const first = await post(
      "/register",
      registration("lease-takeover-test", "instance-original", 52501),
    );
    expect(first.status).toBe(200);
    expect(first.json.role).toBe("owner");

    const standby = await post(
      "/register",
      registration("lease-takeover-test", "instance-standby", 52502),
    );
    expect(standby.status).toBe(200);
    expect(standby.json.role).toBe("owner");
    expect(standby.json.id).toMatch(/^lease-takeover-test-[0-9a-f]{4,8}$/);

    await Bun.sleep(LEASE_TTL_MS + 50);

    const takeover = await post(
      "/register",
      registration("lease-takeover-test", "instance-standby", 52502),
    );
    expect(takeover.status).toBe(200);
    expect(takeover.json.role).toBe("owner");
    expect(takeover.json.id).toBe("lease-takeover-test");
    expect(typeof takeover.json.lease_id).toBe("string");
    expect(takeover.json.lease_id).not.toBe(first.json.lease_id);

    const visibleOwner = await listPeer("lease-takeover-test");
    expect(visibleOwner?.pid).toBe(52502);

    const staleHeartbeat = await post("/heartbeat", {
      id: "lease-takeover-test",
      instance_id: "instance-original",
      lease_id: first.json.lease_id,
    });
    expect(staleHeartbeat.status).toBe(409);
  });

  test("an expired v2 lease permits a legacy rollback without exposing the old lease", async () => {
    const owner = await post(
      "/register",
      registration("lease-legacy-rollback", "instance-v2", 52601),
    );
    expect(owner.json.role).toBe("owner");
    await Bun.sleep(LEASE_TTL_MS + 50);

    const legacy = await post("/register", {
      requested_id: "lease-legacy-rollback",
      pid: 52602,
      cwd: "/tmp/lease-legacy-rollback",
      git_root: null,
      tty: null,
      machine: "delivery-protocol-testbox",
      summary: "legacy rollback",
    });
    expect(legacy.status).toBe(200);
    expect(legacy.json).toEqual({ id: "lease-legacy-rollback" });

    const heartbeat = await post("/heartbeat", { id: "lease-legacy-rollback" });
    expect(heartbeat.status).toBe(200);
    expect(heartbeat.json.found).toBe(true);
  });
});

describe("leased message delivery", () => {
  test("an unacked claim is redelivered after visibility timeout and ack is final", async () => {
    const sender = await post("/register", {
      requested_id: "lease-sender-test",
      pid: 53001,
      cwd: "/tmp/lease-sender-test",
      git_root: null,
      tty: null,
      machine: "delivery-protocol-testbox",
      summary: "legacy sender",
    });
    expect(sender.status).toBe(200);

    const receiver = await post(
      "/register",
      registration("lease-delivery-test", "instance-receiver", 53002),
    );
    expect(receiver.status).toBe(200);
    expect(receiver.json.role).toBe("owner");
    const leaseId = receiver.json.lease_id;
    expect(typeof leaseId).toBe("string");

    const sent = await post("/send-message", {
      from_id: "lease-sender-test",
      to_id: "lease-delivery-test",
      text: "redeliver until explicitly acknowledged",
    });
    expect(sent.status).toBe(200);
    expect(sent.json.ok).toBe(true);

    const claimBody = {
      id: "lease-delivery-test",
      instance_id: "instance-receiver",
      lease_id: leaseId,
    };
    const firstClaim = await post("/claim-messages", claimBody);
    expect(firstClaim.status).toBe(200);
    const firstMessages = firstClaim.json.messages as Array<JsonObject>;
    expect(firstMessages).toHaveLength(1);
    expect(firstMessages[0]?.text).toBe("redeliver until explicitly acknowledged");
    const messageId = firstMessages[0]?.id;
    expect(typeof messageId).toBe("number");

    const hiddenClaim = await post("/claim-messages", claimBody);
    expect(hiddenClaim.status).toBe(200);
    expect(hiddenClaim.json.messages).toEqual([]);

    await Bun.sleep(VISIBILITY_TIMEOUT_MS + 50);
    const redelivery = await post("/claim-messages", claimBody);
    expect(redelivery.status).toBe(200);
    const redeliveredMessages = redelivery.json.messages as Array<JsonObject>;
    expect(redeliveredMessages.map((message) => message.id)).toEqual([messageId]);

    const ack = await post("/ack-messages", {
      ...claimBody,
      message_ids: [messageId],
    });
    expect(ack.status).toBe(200);
    expect(ack.json.ok).toBe(true);
    expect(ack.json.acked).toBe(1);

    await Bun.sleep(VISIBILITY_TIMEOUT_MS + 50);
    const afterAck = await post("/claim-messages", claimBody);
    expect(afterAck.status).toBe(200);
    expect(afterAck.json.messages).toEqual([]);
  });

  test("leased sender identity is fenced on mutation endpoints", async () => {
    const sender = await post(
      "/register",
      registration("lease-mutation-sender", "instance-mutation", 53501),
    );
    expect(sender.status).toBe(200);
    const receiver = await post("/register", {
      requested_id: "lease-mutation-receiver",
      pid: 53502,
      cwd: "/tmp/lease-mutation-receiver",
      git_root: null,
      tty: null,
      machine: "delivery-protocol-testbox",
      summary: "legacy receiver",
    });
    expect(receiver.status).toBe(200);

    const staleSummary = await post("/set-summary", {
      id: "lease-mutation-sender",
      summary: "must not apply",
      instance_id: "stale-instance",
      lease_id: "stale-lease",
    });
    expect(staleSummary.status).toBe(409);

    const spoofedSend = await post("/send-message", {
      from_id: "lease-mutation-sender",
      to_id: "lease-mutation-receiver",
      text: "must not enqueue",
    });
    expect(spoofedSend.status).toBe(409);

    const authorizedSend = await post("/send-message", {
      from_id: "lease-mutation-sender",
      to_id: "lease-mutation-receiver",
      text: "lease-authenticated send",
      instance_id: "instance-mutation",
      lease_id: sender.json.lease_id,
    });
    expect(authorizedSend.status).toBe(200);
    expect(authorizedSend.json.ok).toBe(true);

    const received = await post("/poll-messages", { id: "lease-mutation-receiver" });
    expect((received.json.messages as Array<JsonObject>).map((message) => message.text)).toEqual([
      "lease-authenticated send",
    ]);
  });
});

describe("legacy delivery compatibility", () => {
  test("payload v1 registration and destructive poll continue to work", async () => {
    const sender = await post("/register", {
      requested_id: "legacy-poll-sender",
      pid: 54001,
      cwd: "/tmp/legacy-poll-sender",
      git_root: null,
      tty: null,
      machine: "delivery-protocol-testbox",
      summary: "legacy sender",
    });
    const receiver = await post("/register", {
      requested_id: "legacy-poll-receiver",
      pid: 54002,
      cwd: "/tmp/legacy-poll-receiver",
      git_root: null,
      tty: null,
      machine: "delivery-protocol-testbox",
      summary: "legacy receiver",
    });
    expect(sender.status).toBe(200);
    expect(receiver.status).toBe(200);

    const sent = await post("/send-message", {
      from_id: "legacy-poll-sender",
      to_id: "legacy-poll-receiver",
      text: "legacy poll payload",
    });
    expect(sent.json.ok).toBe(true);

    const firstPoll = await post("/poll-messages", { id: "legacy-poll-receiver" });
    expect(firstPoll.status).toBe(200);
    const firstMessages = firstPoll.json.messages as Array<JsonObject>;
    expect(firstMessages).toHaveLength(1);
    expect(firstMessages[0]?.text).toBe("legacy poll payload");

    const secondPoll = await post("/poll-messages", { id: "legacy-poll-receiver" });
    expect(secondPoll.status).toBe(200);
    expect(secondPoll.json.messages).toEqual([]);
  });
});


describe("instance-addressed board delivery", () => {
  test("same-instance delivery acknowledges, pinned replacement cannot claim or poll queued answer", async () => {
    const target = await post('/register', registration('board-instance-target', 'board-instance-original', 70001));
    const sender = await post('/register', registration('board-instance-sender', 'board-instance-sender1', 70002));
    const send = (extra: JsonObject) => post(extra.to_instance_id && !process.env.BINDING_BASELINE ? '/send-instance-message' : '/send-message', {from_id: sender.json.id, instance_id:'board-instance-sender1', lease_id:sender.json.lease_id,
      to_id:target.json.id, text:'labelled isolated board answer', ...extra});
    if (!process.env.BINDING_BASELINE) expect(((await fetch(BASE+'/health').then(r=>r.json())) as JsonObject).instance_delivery).toBe(true);
    const normal = await send({to_instance_id:'board-instance-original', client_message_id:'bound-normal'});
    expect(normal.status).toBe(200);
    const owner={id:target.json.id,instance_id:'board-instance-original',lease_id:target.json.lease_id};
    const claimed=await post('/claim-messages',owner);
    expect((claimed.json.messages as JsonObject[]).some(m=>m.id===normal.json.message_id)).toBe(true);
    expect((await post('/ack-messages',{...owner,message_ids:[normal.json.message_id]})).status).toBe(200);
    const queued=await send({to_instance_id:'board-instance-original',client_message_id:'bound-queued'});
    expect(queued.status).toBe(200);
    if (!process.env.BINDING_BASELINE) expect((await send({to_instance_id:'different-instance',client_message_id:'bound-queued'})).status).toBe(409);
    // Expire only this isolated fixture lease; leave queued mail in place.
    const {Database}=await import('bun:sqlite');const local=new Database(DB);
    local.run("UPDATE peer_leases SET expires_at='2000-01-01T00:00:00Z' WHERE peer_id=?",[target.json.id as string]);
    const replacement=await post('/register', registration('board-instance-target','board-instance-replacement',70003));
    expect(replacement.json.id).toBe(target.json.id);
    const next={id:replacement.json.id,instance_id:'board-instance-replacement',lease_id:replacement.json.lease_id};
    const wrong=await post('/claim-messages',next);
    expect(wrong.status).toBe(200);
    expect((wrong.json.messages as JsonObject[]).some(m=>m.id===queued.json.message_id)).toBe(false);
    expect((await send({to_instance_id:'board-instance-original'})).status).toBe(409);
    // Legacy mail remains compatible even on the replacement process.
    const legacy=await send({});expect(legacy.status).toBe(200);
    const nextMail=await post('/claim-messages',next);
    expect((nextMail.json.messages as JsonObject[]).some(m=>m.id===legacy.json.message_id)).toBe(true);
    local.run('DELETE FROM peer_leases WHERE peer_id=?',[target.json.id as string]);
    const polled=await post('/poll-messages',{id:target.json.id});
    expect(polled.status).toBe(200);
    expect((polled.json.messages as JsonObject[]).some(m=>m.id===queued.json.message_id)).toBe(false);
    local.close();
  });
});

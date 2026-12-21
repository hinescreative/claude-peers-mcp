import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import {
  toolFacts,
  scanner,
  pickup,
  resolveAnswer,
  type Snapshot,
  type Send,
  type Incoming,
  type Check,
} from "./source.ts";
import { ledger, publicReport, type Fleet } from "./ledger.ts";
import { initQueue, stage, nextReply } from "./recovery.ts";
import { readerCommand, readerFailure } from "./transport.ts";
import { isPublisher, managedEntry } from "../shared/t3.ts";

test("reader logs expose only fixed failure categories", () => {
  expect(
    readerFailure("ssh: connect to host other port 22: Connection timed out"),
  ).toBe("connection timeout");
  expect(readerFailure("SQLITE_ERROR: no such column: privateField")).toBe(
    "T3 schema mismatch",
  );
  expect(readerFailure("Bun error: Cannot find module /private/path")).toBe(
    "missing reader, runtime or T3 data",
  );
  expect(readerFailure("private payload")).toBe("");
});

const now = Date.now(),
  iso = new Date(now).toISOString();
const sent: Send = {
  kind: "send",
  source: "sender",
  env: "b",
  target: "receiver",
  message: "message:mcp:1",
  run: "run:1",
  delivery: "started",
  at: now - 100,
};
const arrival: Incoming = {
  kind: "incoming",
  from: "a",
  source: "sender",
  target: "receiver",
  message: sent.message,
  run: sent.run,
  status: "completed",
  answer: "final",
  primary: true,
  at: now,
};
const check: Check = {
  kind: "wait",
  source: "sender",
  target: "receiver",
  run: sent.run,
  env: "b",
  at: now,
  status: "completed",
};
const read: Check = { ...check, kind: "read", answers: ["final"] };
function fleet(...checks: Check[]): Fleet {
  return new Map([
    ["one", { env: "a", at: now, facts: [sent, sent, ...checks] }],
    ["two", { env: "b", at: now, facts: [arrival] }],
  ]);
}

test("native sends from string, structured, Claude and direct tool envelopes retain no text", () => {
  const out = {
    threadId: sent.target,
    runId: sent.run,
    messageId: sent.message,
    delivery: "started",
    link: "private",
  };
  expect(
    toolFacts(
      {
        toolName: "t3-code.t3_thread_send",
        threadId: "sender",
        completedAt: iso,
        status: "completed",
        input: { tool_input: { environmentId: "b", threadId: "receiver" } },
        output: {
          server_name: "t3-code",
          tool_name: "t3_thread_send",
          output: { OkayOutput: JSON.stringify(out) },
        },
      },
      "a",
    ),
  ).toEqual([{ ...sent, at: now }]);
  for (const [toolName, output] of [
    ["t3-code.t3_thread_send", JSON.stringify(out)],
    ["mcp__t3-code__t3_thread_send", { structuredContent: out }],
    [
      "mcp__t3_code__t3_thread_send",
      { content: [{ type: "text", text: JSON.stringify(out) }] },
    ],
    ["t3-code_t3_thread_send", out],
  ]) {
    const tool = {
      toolName,
      output,
      status: "completed",
      threadId: "sender",
      completedAt: iso,
      input: { environmentId: "b", threadId: "receiver", message: "private" },
    };
    expect(toolFacts(tool, "a")).toEqual([{ ...sent, at: now }]);
    expect(toolFacts({ ...tool, output: "malformed" }, "a")).toEqual([]);
    expect(
      toolFacts({ ...tool, toolName: "fake_t3_thread_send" }, "a"),
    ).toEqual([]);
  }
});

test("PC to Mini pattern: timeout, completion, then exact answer read", () => {
  const timeout: Check = {
    ...check,
    timeout: true,
    status: "running",
    at: now - 10,
  };
  const f = fleet(timeout, check);
  const rows = ledger(f, now);
  expect(rows).toHaveLength(1);
  expect(rows[0]).toMatchObject({
    state: "available",
    timeout: true,
    waits: 2,
  });
  const report = publicReport(f, ["one", "two"], now);
  expect(report.receipts[0]).not.toHaveProperty("handle");
  expect(ledger(fleet(timeout, check, read), now)[0]?.state).toBe("received");
  expect(ledger(fleet({ ...check, output: true }), now)[0]?.state).toBe(
    "received",
  );
  const target = f.get("two")!;
  target.facts = [{ ...arrival, status: "running", answer: null }];
  expect(ledger(fleet(timeout), now)[0]?.state).toBe("available");
  f.get("one")!.facts = [sent, timeout];
  expect(ledger(f, now)[0]?.state).toBe("timed_out");
  target.facts = [{ ...arrival, status: "interrupted", answer: null }];
  expect(ledger(f, now)[0]?.state).toBe("failed");
  expect(ledger(f, now + 86_400_001)).toEqual([]);
});

test("a different reader, run, assistant update, stale host or steering cannot close a request", () => {
  for (const patch of [
    { source: "wrong" },
    { target: "wrong" },
    { env: "wrong" },
    { run: "wrong" },
    { answers: ["progress"] },
    { at: now - 200 },
  ]) {
    expect(ledger(fleet({ ...read, ...patch }), now)[0]?.state).toBe(
      "available",
    );
  }
  expect(ledger(fleet(), now + 65000)[0]?.state).toBe("unconfirmed");
  const f = fleet(read);
  f.get("two")!.facts = [{ ...arrival, from: "wrong" }];
  expect(ledger(f, now)[0]?.state).toBe("unconfirmed");
  f.get("two")!.facts = [{ ...arrival, primary: false }];
  expect(ledger(f, now)[0]?.state).toBe("unconfirmed");
});

test("trimmed sends can be identified from authenticated receiver provenance", () => {
  const f = fleet();
  f.get("one")!.facts = [];
  expect(ledger(f, now)[0]).toMatchObject({
    state: "available",
    delivery: "observed",
  });
  f.delete("one");
  expect(ledger(f, now)[0]).toMatchObject({
    state: "available",
    freshSource: false,
    handle: arrival,
  });
});

test("only a complete matching assistant item is read evidence", () => {
  const item = {
    messageId: "final",
    runId: "run:1",
    type: "assistant_message",
    status: "completed",
    sourceThreadId: "receiver",
    text: "private",
  };
  const tool = {
    toolName: "t3-code.t3_thread_read",
    threadId: "sender",
    status: "completed",
    updatedAt: iso,
    input: { threadId: "receiver", environmentId: "b" },
  };
  const facts = (patch: object) =>
    toolFacts(
      {
        ...tool,
        output: {
          thread: { threadId: "receiver" },
          items: [{ ...item, ...patch }],
        },
      },
      "a",
    );
  expect(facts({})[0]).toMatchObject({ answers: ["final"] });
  expect(facts({ textTruncated: true })[0]?.kind).toBe("attempt");
  expect(facts({ sourceThreadId: "fork" })[0]?.kind).toBe("attempt");
  expect(facts({ type: "reasoning" })[0]?.kind).toBe("attempt");
  expect(facts({ text: "" })[0]?.kind).toBe("attempt");
});

test("read-only scanner follows a running tool and linked request, recovers only its final answer", () => {
  const db = new Database(":memory:");
  db.exec(`
    CREATE TABLE orchestration_v2_projection_turn_items(turn_item_id TEXT PRIMARY KEY,type TEXT,status TEXT,payload_json TEXT);
    CREATE TABLE orchestration_v2_projection_messages(message_id TEXT PRIMARY KEY,thread_id TEXT,run_id TEXT,role TEXT,streaming INT,created_at TEXT,payload_json TEXT);
    CREATE TABLE orchestration_v2_projection_runs(run_id TEXT,thread_id TEXT,status TEXT,payload_json TEXT);
  `);
  const tool = {
    toolName: "t3-code.t3_thread_send",
    threadId: "sender",
    input: { threadId: "receiver" },
    status: "completed",
    completedAt: iso,
    output: {
      threadId: "receiver",
      messageId: sent.message,
      runId: sent.run,
      delivery: "started",
    },
  };
  db.run(
    "INSERT INTO orchestration_v2_projection_turn_items VALUES ('tool','dynamic_tool','running',?)",
    [JSON.stringify(tool)],
  );
  db.run(
    "INSERT INTO orchestration_v2_projection_runs VALUES ('run:1','receiver','running',?)",
    [JSON.stringify({ userMessageId: sent.message })],
  );
  function add(id: string, role: string, data: object) {
    db.run(
      "INSERT INTO orchestration_v2_projection_messages VALUES (?,'receiver','run:1',?,0,?,?)",
      [id, role, iso, JSON.stringify(data)],
    );
  }
  add(sent.message, "user", {
    linkedSender: { threadId: "sender", environmentId: "a" },
    creationSource: "mcp",
    text: "private",
  });
  add("progress", "assistant", { text: "intermediate" });
  const scan = scanner(db, "b");
  expect(scan(now).facts).toMatchObject([
    { kind: "incoming", answer: null, status: "running" },
  ]);
  add("final", "assistant", { text: "private answer" });
  db.exec(
    "UPDATE orchestration_v2_projection_runs SET status='completed';UPDATE orchestration_v2_projection_turn_items SET status='completed'; PRAGMA query_only=ON",
  );
  const result = scan(now);
  expect(result.facts).toHaveLength(2);
  expect(result.facts).toContainEqual(arrival);
  expect(JSON.stringify(result)).not.toContain("private");
  expect(scan(now)).toEqual(result);
  expect(pickup(db, arrival, "b")).toBe("private answer");
  for (const patch of [
    { source: "another" },
    { from: "elsewhere" },
    { message: "other" },
    { answer: "progress" },
    { run: "run:2" },
  ]) {
    expect(() => pickup(db, { ...arrival, ...patch }, "b")).toThrow();
  }
  db.exec(
    "PRAGMA query_only=OFF; UPDATE orchestration_v2_projection_runs SET status='failed'; PRAGMA query_only=ON",
  );
  const failed = { ...arrival, answer: undefined };
  expect(resolveAnswer(db, failed, "b")).toEqual({ failed: true });
  expect(() =>
    resolveAnswer(db, { ...failed, source: "other" }, "b"),
  ).toThrow();
  expect(() => pickup(db, arrival, "b")).toThrow();
  db.close();
});

test("a terminal failure is returned once, never with partial text or another thread's details", async () => {
  const db = initQueue(new Database(":memory:"));
  stage(
    db,
    { at: now, env: "a", facts: [sent, { ...check, status: "failed" }] },
    now - 5000,
  );
  const failed = async () => ({ failed: true as const });
  const addr = { source: sent.source, from: "a" };
  expect(
    await nextReply(db, { ...addr, source: "wrong" }, failed, now + 65000),
  ).toBeUndefined();
  const reply = await nextReply(db, addr, failed, now + 65000);
  expect(reply).toMatchObject({ status: "failed", runId: sent.run });
  expect(reply).not.toHaveProperty("text");
  expect(await nextReply(db, addr, failed, now + 200000)).toBeUndefined();
  db.close();
});

test("the marked T3 entry always publishes, regardless of launch order or restart", () => {
  const legacy = { T3CODE_THREAD_ID: "thread" };
  expect(
    managedEntry({
      enabled: true,
      transport: { env: [{ name: "PEERS_T3_MANAGED", value: "1" }] },
    }),
  ).toBe(true);
  expect(
    managedEntry({
      enabled: false,
      transport: { env: { PEERS_T3_MANAGED: "1" } },
    }),
  ).toBe(false);
  const managed = { ...legacy, PEERS_T3_MANAGED: "1" };
  for (const env of [legacy, managed, managed, legacy]) {
    expect(isPublisher(env, () => true)).toBe(env === managed);
  }
  expect(isPublisher({}, () => true)).toBe(true);
  expect(isPublisher(legacy, () => false)).toBe(true);
});

test("only actual requests enter recovery and only the sender gets a verified answer once", async () => {
  const db = initQueue(new Database(":memory:"));
  const address = { from: "a", source: "sender" };
  const offer = async () => ({ text: "private answer", answer: "msg" });
  const queue = (...facts: Snapshot["facts"]) =>
    stage(db, { env: "a", at: now, facts }, now - 5000);
  for (const items of [
    [sent],
    [check],
    [sent, { ...check, output: true }],
    [sent, check, { ...check, kind: "attempt" as const, run: "*" }],
    [{ ...sent, delivery: "steered" }, check],
    [sent, { ...check, run: "other" }],
  ]) {
    queue(...items);
    expect(await nextReply(db, address, offer, now + 90_000)).toBeUndefined();
  }
  queue(sent, check);
  expect(await nextReply(db, address, offer, now)).toBeUndefined();
  expect(
    await nextReply(db, { ...address, source: "wrong" }, offer, now + 61000),
  ).toBeUndefined();
  expect(
    await nextReply(db, { ...address, from: "other" }, offer, now + 61000),
  ).toBeUndefined();
  const both = await Promise.all([
    nextReply(db, address, offer, now + 61000),
    nextReply(db, address, offer, now + 61000),
  ]);
  expect(both.filter(Boolean)).toHaveLength(1);
  expect(both[0]).toMatchObject({
    text: "private answer",
    runId: sent.run,
    messageId: "msg",
  });
  queue(sent, check);
  expect(await nextReply(db, address, offer, now + 200_000)).toBeUndefined();
  expect(JSON.stringify(db.query("SELECT * FROM pending").all())).not.toContain(
    "private answer",
  );
  db.close();
});

test("failed lookups stay retrievable, and a concurrent native read cancels the offer", async () => {
  const db = initQueue(new Database(":memory:"));
  const address = { from: "a", source: "sender" };
  const snap = { env: "a", at: now, facts: [sent, check] };
  stage(db, snap, now - 5000);
  await expect(
    nextReply(
      db,
      address,
      async () => {
        throw Error("asleep");
      },
      now + 61000,
    ),
  ).rejects.toThrow("asleep");
  let calls = 0;
  const res = await nextReply(
    db,
    address,
    async () => {
      calls++;
      stage(db, { ...snap, facts: [sent, check, read] }, now - 5000);
      return { text: "another", answer: "123" };
    },
    now + 200000,
  );
  expect(calls).toBe(1);
  expect(res).toBeUndefined();
  db.close();
});

test("reading progress never suppresses recovery of a later answer", async () => {
  for (const answer of ["final", "progress"]) {
    const db = initQueue(new Database(":memory:"));
    stage(
      db,
      {
        env: "a",
        at: now,
        facts: [sent, check, { ...read, answers: [answer] }],
      },
      now - 5000,
    );
    const result = await nextReply(
      db,
      { from: "a", source: "sender" },
      async () => ({ answer: "final", text: "final result" }),
      now + 61000,
    );
    expect(!!result).toBe(answer === "progress");
    db.close();
  }
});

test("a completed wait with no usable output and a header-only read are not delivery", () => {
  const trimmed = toolFacts(
    {
      toolName: "t3-code.t3_thread_read",
      threadId: "sender",
      input: { threadId: "receiver", environmentId: "b" },
      status: "completed",
      updatedAt: iso,
      output: { thread: { threadId: "receiver" } },
    },
    "a",
  );
  const f = fleet(check, ...(trimmed as Check[]));
  f.get("two")!.facts = [{ ...arrival, completedAt: now - 10 }];
  expect(ledger(f, now)[0]).toMatchObject({
    attempted: true,
    state: "available",
    intent: "requested",
  });
  expect(ledger(fleet(), now)[0]?.intent).toBe("unknown");
  for (const output of [" ", {}, [], null, { answer: "" }]) {
    const facts = toolFacts(
      {
        toolName: "t3-code.t3_thread_wait",
        threadId: "sender",
        status: "completed",
        updatedAt: iso,
        input: { threadId: "receiver" },
        output: {
          threadId: "receiver",
          runId: "run:1",
          status: "completed",
          timedOut: false,
          output,
        },
      },
      "a",
    );
    expect(facts[0]).toMatchObject({ kind: "wait", output: false });
  }
});

test("a fixed reader command has no executable stdin and refuses untrusted arguments", () => {
  expect(readerCommand("machine", false, "once").slice(-2)).toEqual([
    "mcp-servers/claude-peers-mcp/receipts/reader.ts",
    "once",
  ]);
  expect(() => readerCommand("machine bad", false)).toThrow();
  expect(() => readerCommand("machine", false, ";")).toThrow();
});

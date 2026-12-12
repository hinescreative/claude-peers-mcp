import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import {
  toolFacts,
  scanner,
  pickup,
  type Send,
  type Incoming,
  type Check,
} from "./source.ts";
import { ledger, publicReport, type Fleet } from "./ledger.ts";
import { inbox } from "./report.ts";
import { elect } from "../shared/t3.ts";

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
  expect(inbox(report, "a", "sender")).toHaveLength(1);
  expect(inbox(report, "b", "sender")).toHaveLength(0);
  expect(inbox(report, "a", "other")).toHaveLength(0);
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
  expect(ledger(f, now)[0]?.state).toBe("unconfirmed");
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
  expect(facts({ textTruncated: true })).toEqual([]);
  expect(facts({ sourceThreadId: "fork" })).toEqual([]);
  expect(facts({ type: "reasoning" })).toEqual([]);
  expect(facts({ text: "" })).toEqual([]);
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
  db.close();
});

test("one tool publisher per T3 parent, dead owners release their slot", () => {
  const db = new Database(":memory:");
  expect(elect(db, "key", 12, () => true)).toBe(true);
  expect(elect(db, "key", 13, () => true)).toBe(false);
  expect(elect(db, "other", 14, () => true)).toBe(true);
  expect(elect(db, "key", 13, () => false)).toBe(true);
  db.close();
});

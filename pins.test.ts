import { afterEach, beforeEach, expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { matchesAgentParent, matchesAgentParentViaProxy, resolvePin, resolveServerPin, t3ThreadForSession } from "./shared/pins.ts";

const THREAD = "mcp:aaaaaaaa-0000-4000-8000-000000000001:fork";
const SESSION_A = "11111111-1111-4111-8111-111111111111";
const SESSION_B = "22222222-2222-4222-8222-222222222222";

let dir: string;
let pinsPath: string;
let dbPath: string;

function addProviderThread(db: Database, threadId: string, sessionId: string, updatedAt: string) {
  db.run(
    "INSERT INTO orchestration_v2_projection_provider_threads (provider_thread_id, thread_id, provider, status, updated_at, payload_json) VALUES (?, ?, 'claudeAgent', 'idle', ?, ?)",
    [`pt-${sessionId}`, threadId, updatedAt, JSON.stringify({ appThreadId: threadId, nativeThreadRef: { driver: "claudeAgent", nativeId: sessionId } })],
  );
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "peers-pins-"));
  pinsPath = join(dir, "pinned-ids.json");
  dbPath = join(dir, "statev2.sqlite");
  const db = new Database(dbPath);
  db.run(
    "CREATE TABLE orchestration_v2_projection_provider_threads (provider_thread_id TEXT PRIMARY KEY, thread_id TEXT, owner_node_id TEXT, provider TEXT NOT NULL, provider_session_id TEXT, status TEXT NOT NULL, first_run_ordinal INTEGER, last_run_ordinal INTEGER, updated_at TEXT NOT NULL, payload_json TEXT NOT NULL)",
  );
  addProviderThread(db, THREAD, SESSION_A, "2026-10-21T00:00:00Z");
  addProviderThread(db, THREAD, SESSION_B, "2026-10-23T00:00:00Z");
  db.close();
});

afterEach(() => rmSync(dir, { recursive: true, force: true }));

test("finds the T3 thread for a Claude session id", () => {
  expect(t3ThreadForSession(dbPath, SESSION_B)).toBe(THREAD);
  expect(t3ThreadForSession(dbPath, "33333333-3333-4333-8333-333333333333")).toBeUndefined();
  expect(t3ThreadForSession(join(dir, "missing.sqlite"), SESSION_B)).toBeUndefined();
});

test("a thread pin holds for every session under that thread, with its nickname", async () => {
  writeFileSync(pinsPath, JSON.stringify({ [THREAD]: { id: "mac-assistant", nickname: "assistant" } }));
  for (const sessionId of [SESSION_A, SESSION_B]) {
    expect(await resolvePin({ sessionId, pinsPath, t3StatePath: dbPath, waitMs: 0 })).toEqual({
      id: "mac-assistant",
      nickname: "assistant",
      key: THREAD,
    });
  }
});

test("a session id pin still works and wins over a thread pin", async () => {
  writeFileSync(pinsPath, JSON.stringify({ [SESSION_A]: "mac-old", [THREAD]: "mac-assistant" }));
  expect(await resolvePin({ sessionId: SESSION_A, pinsPath, t3StatePath: dbPath, waitMs: 0 })).toEqual({ id: "mac-old", key: SESSION_A });
  expect(await resolvePin({ sessionId: SESSION_B, pinsPath, t3StatePath: dbPath, waitMs: 0 })).toEqual({ id: "mac-assistant", key: THREAD });
});

test("no pin for other threads, bad ids, or a missing pins file", async () => {
  writeFileSync(pinsPath, JSON.stringify({ "mcp:other": "mac-other", [THREAD]: { id: "bad id!" } }));
  expect(await resolvePin({ sessionId: SESSION_B, pinsPath, t3StatePath: dbPath, waitMs: 0 })).toBeUndefined();
  expect(await resolvePin({ sessionId: SESSION_B, pinsPath: join(dir, "none.json"), t3StatePath: dbPath, waitMs: 0 })).toBeUndefined();
  expect(await resolvePin({ sessionId: undefined, pinsPath, t3StatePath: dbPath, waitMs: 0 })).toBeUndefined();
});

test("waits for T3 to record a new session, then stops at the deadline", async () => {
  writeFileSync(pinsPath, JSON.stringify({ [THREAD]: "mac-assistant" }));
  const late = "44444444-4444-4444-8444-444444444444";
  setTimeout(() => {
    const db = new Database(dbPath);
    addProviderThread(db, THREAD, late, "2026-10-23T01:00:00Z");
    db.close();
  }, 100);
  expect(await resolvePin({ sessionId: late, pinsPath, t3StatePath: dbPath, waitMs: 2000, stepMs: 25 })).toEqual({ id: "mac-assistant", key: THREAD });

  const started = Date.now();
  expect(await resolvePin({ sessionId: "55555555-5555-4555-8555-555555555555", pinsPath, t3StatePath: dbPath, waitMs: 150, stepMs: 25 })).toBeUndefined();
  expect(Date.now() - started).toBeLessThan(1000);
});

const LAUNCH = "mcp:launch:" + "b".repeat(64);
const THREAD_PIN = { id: "fixture-thread", nickname: "fixture" };

function managedFixture() {
  writeFileSync(pinsPath, JSON.stringify({ [LAUNCH]: THREAD_PIN, [SESSION_A]: "fixture-session", [THREAD]: "fixture-old" }));
  const db = new Database(dbPath);
  db.exec(`
    CREATE TABLE orchestration_v2_projection_threads (
      thread_id TEXT, active_provider_thread_id TEXT, archived_at TEXT, deleted_at TEXT, payload_json TEXT);
    CREATE TABLE orchestration_v2_projection_runs (
      thread_id TEXT, provider_thread_id TEXT, provider TEXT, status TEXT);
    CREATE TABLE orchestration_v2_projection_provider_sessions (
      thread_id TEXT, provider_session_id TEXT, provider TEXT, status TEXT);
    INSERT INTO orchestration_v2_projection_threads VALUES ('${LAUNCH}', 'pt', NULL, NULL, '{}');
    INSERT INTO orchestration_v2_projection_provider_threads
      (provider_thread_id,thread_id,provider_session_id,provider,status,updated_at,payload_json)
      VALUES ('pt','${LAUNCH}','current','antigravity','active','2026-12-01','{}');
    INSERT INTO orchestration_v2_projection_runs VALUES ('${LAUNCH}','pt','antigravity','running');
    INSERT INTO orchestration_v2_projection_provider_sessions VALUES
      ('${LAUNCH}','old','claudeAgent','stopped'), ('${LAUNCH}','current','antigravity','ready');
  `);
  db.close();
  return { T3CODE_THREAD_ID: LAUNCH, PEERS_T3_MANAGED: "1", CLAUDE_PEERS_PINS_FILE: pinsPath, CLAUDE_PEERS_T3_STATE_DB: dbPath };
}

test("a direct managed Antigravity publisher resolves its launch pin without a Claude session", async () => {
  const env = managedFixture();
  expect(await resolveServerPin(true, env, () => true, 0)).toEqual({ ...THREAD_PIN, key: LAUNCH });
  expect(await resolveServerPin(false, env, () => true, 0)).toBeUndefined();
  expect(await resolveServerPin(true, env, () => false, 0)).toBeUndefined();
  for (const change of [
    { CLAUDE_PEER_ID: "explicit" },
    { CODEX_PEER_ID: "explicit" },
    { PEERS_T3_MANAGED: "" },
    { T3CODE_THREAD_ID: LAUNCH + ":fork" },
    { T3CODE_THREAD_ID: "mcp:launch:" + "c".repeat(64) },
    { T3CODE_THREAD_ID: "thread:delegated-task:child" },
    { CLAUDE_PEERS_T3_STATE_DB: join(dir, "missing.db") },
  ]) {
    expect(await resolveServerPin(true, { ...env, ...change }, () => true, 0)).toBeUndefined();
  }
  writeFileSync(pinsPath, JSON.stringify({ [LAUNCH]: { id: "invalid id!" } }));
  expect(await resolveServerPin(true, env, () => true, 0)).toBeUndefined();
});

test("explicit IDs win and known Claude sessions keep session/thread pin precedence", async () => {
  const env = { ...managedFixture(), CLAUDE_CODE_SESSION_ID: SESSION_A };
  const resolve = (other: NodeJS.ProcessEnv) => resolveServerPin(true, { ...env, ...other }, () => true, 0);
  expect(await resolve({ CLAUDE_PEER_ID: "explicit" })).toBeUndefined();
  expect(await resolve({})).toEqual({ id: "fixture-session", key: SESSION_A });
  expect(await resolve({ CLAUDE_CODE_SESSION_ID: SESSION_B })).toEqual({ id: "fixture-old", key: THREAD });
  expect(await resolve({ CLAUDE_CODE_SESSION_ID: "unmapped" })).toBeUndefined();
});

test("a shell, another provider, or nested agent is not a direct T3 publisher", () => {
  const status = "Name:\tagy\nPPid:\t200\nUid:\t10\n";
  expect(matchesAgentParent("/opt/bin/agy", status, 200)).toBe(true);
  for (const exe of ["bash", "bun", "codex", "claude", "agy-helper"]) {
    expect(matchesAgentParent("/opt/bin/" + exe, status, 200)).toBe(false);
  }
  expect(matchesAgentParent("/opt/bin/agy", status, 300)).toBe(false);
  expect(matchesAgentParent("/opt/bin/agy", "", 200)).toBe(false);
});

test("a same-binary T3 child proxy spawning agy is accepted while shells and mismatched binaries are rejected", () => {
  const agyStatus = "Name:\tagy\nPPid:\t250\nUid:\t10\n";
  const proxyStatus = "Name:\tt3code\nPPid:\t200\nUid:\t10\n";
  expect(matchesAgentParentViaProxy("/home/u/.local/bin/agy", agyStatus, "/opt/t3/t3code", proxyStatus, "/opt/t3/t3code", 200)).toBe(true);
  expect(matchesAgentParentViaProxy("/home/u/.local/bin/agy", agyStatus, "/usr/bin/bash", proxyStatus, "/opt/t3/t3code", 200)).toBe(false);
  expect(matchesAgentParentViaProxy("/home/u/.local/bin/bash", agyStatus, "/opt/t3/t3code", proxyStatus, "/opt/t3/t3code", 200)).toBe(false);
  expect(matchesAgentParentViaProxy("/home/u/.local/bin/agy", agyStatus, "/opt/t3/t3code", proxyStatus, "/opt/t3/t3code", 999)).toBe(false);
  expect(matchesAgentParentViaProxy("/home/u/.local/bin/agy", agyStatus, "/opt/t3/t3code", proxyStatus, "", 200)).toBe(false);
});

test.each([
  "UPDATE orchestration_v2_projection_threads SET active_provider_thread_id='other'",
  "UPDATE orchestration_v2_projection_threads SET archived_at='2026-12-01'",
  "UPDATE orchestration_v2_projection_threads SET deleted_at='2026-12-01'",
  `UPDATE orchestration_v2_projection_threads SET payload_json='{"lineage":{"parentThreadId":"parent"}}'`,
  "UPDATE orchestration_v2_projection_provider_threads SET provider='claudeAgent'",
  "UPDATE orchestration_v2_projection_provider_threads SET status='idle'",
  "UPDATE orchestration_v2_projection_runs SET status='completed'",
  "UPDATE orchestration_v2_projection_provider_sessions SET status='stopped' WHERE provider='antigravity'",
  `INSERT INTO orchestration_v2_projection_runs VALUES ('${LAUNCH}','other','claudeAgent','running')`,
  `UPDATE orchestration_v2_projection_provider_sessions SET status='ready' WHERE provider='claudeAgent'`,
])("rejects managed pin when DB state fails invariant: %s", async (sql) => {
  const env = managedFixture();
  const db = new Database(dbPath);
  db.exec(sql);
  db.close();
  expect(await resolveServerPin(true, env, () => true, 0)).toBeUndefined();
});

test("waits for active Antigravity run to appear within deadline", async () => {
  const env = managedFixture();
  const db = new Database(dbPath);
  db.exec("UPDATE orchestration_v2_projection_runs SET status='completed'");
  db.close();
  setTimeout(() => {
    const d = new Database(dbPath);
    d.exec("UPDATE orchestration_v2_projection_runs SET status='running'");
    d.close();
  }, 150);
  expect(await resolveServerPin(true, env, () => true, 1500)).toEqual({ ...THREAD_PIN, key: LAUNCH });
});

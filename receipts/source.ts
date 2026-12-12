import { Database } from "bun:sqlite";
import { homedir } from "node:os";
import { join } from "node:path";
import { readFileSync } from "node:fs";

export type Send = {
  kind: "send";
  source: string;
  target: string;
  env: string;
  message: string;
  run: string;
  at: number;
  delivery: string;
  expectsOutput?: boolean;
};
export type Check = {
  kind: "wait" | "read" | "attempt";
  source: string;
  target: string;
  env: string;
  run: string;
  at: number;
  timeout?: boolean;
  status?: string;
  output?: boolean;
  answers?: string[];
};
export type Incoming = {
  kind: "incoming";
  from: string;
  source: string;
  target: string;
  run: string;
  message: string;
  at: number;
  status: string;
  answer: string | null;
  primary: boolean;
  completedAt?: number;
};
export type Fact = Send | Check | Incoming;
export const terminal = new Set([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
  "rolled_back",
]);
export const retention = 24 * 3600_000;
export const valid = (s: unknown): s is string =>
  typeof s === "string" && /^[a-zA-Z0-9_:.%~-]{1,512}$/.test(s);

function object(value: any) {
  if (typeof value === "string") {
    try {
      value = JSON.parse(value);
    } catch {
      return null;
    }
  }
  return value && typeof value === "object" ? value : null;
}

// Providers use different MCP envelopes. Never parse a transcript or a prompt as a tool.
export function toolFacts(tool: any, local: string): (Send | Check)[] {
  const match =
    /^(?:mcp__t3[-_]code__|t3[-_]code[._])t3_thread_(send|wait|read)$/.exec(
      tool.toolName,
    );
  if (!match || tool.status !== "completed" || !valid(tool.threadId)) return [];
  const wrapped =
    tool.output?.server_name === "t3-code" &&
    tool.output?.tool_name === "t3_thread_" + match[1];
  const input = object(wrapped ? tool.input?.tool_input : tool.input);
  const raw = object(wrapped ? tool.output?.output?.OkayOutput : tool.output);
  if (!input || !raw || raw.isError) return [];
  const part = raw.content?.[0];
  const result = object(raw.structuredContent ?? part?.text ?? part ?? raw);
  if (!result) return [];
  const at = Date.parse(tool.completedAt ?? tool.updatedAt);
  const env = input.environmentId ?? local;
  const target = input.threadId;
  if (!valid(env) || !valid(target) || !Number.isFinite(at)) return [];
  const base = { source: tool.threadId, target, at, env };
  if (match[1] === "read") {
    if (result.thread?.threadId !== target) return [];
    // A trimmed read proves that the thread was opened, not which answer was read.
    const attempt: Check = { ...base, kind: "attempt", run: "*" };
    if (!Array.isArray(result.items)) return [attempt];
    const reads = new Map<string, string[]>();
    for (const i of result.items) {
      if (
        i?.type !== "assistant_message" ||
        i.status !== "completed" ||
        i.textTruncated ||
        i.nextTextOffset != null ||
        input.textOffset ||
        i.sourceThreadId !== target ||
        !valid(i.messageId) ||
        !valid(i.runId) ||
        !i.text?.trim?.()
      )
        continue;
      const ids = reads.get(i.runId) ?? [];
      ids.push(i.messageId);
      reads.set(i.runId, ids);
    }
    if (!reads.size) return [attempt];
    return Array.from(reads, ([run, answers]) => ({
      ...base,
      kind: "read",
      run,
      answers,
    }));
  }
  if (result.threadId !== target || !valid(result.runId)) return [];
  const run = result.runId;
  if (match[1] === "send") {
    if (
      !valid(result.messageId) ||
      !["started", "steered", "queued", "restarted"].includes(result.delivery)
    )
      return [];
    return [
      {
        ...base,
        kind: "send",
        run,
        message: result.messageId,
        delivery: result.delivery,
        ...(input.outputSchema ? { expectsOutput: true } : {}),
      },
    ];
  }
  if (input.runId && input.runId !== run) return [];
  return [
    {
      ...base,
      kind: "wait",
      run,
      status: valid(result.status) ? result.status : undefined,
      timeout: result.timedOut === true,
      output:
        result.status === "completed" &&
        result.timedOut === false &&
        hasOutput(result.output) &&
        (!result.resultRun || result.resultRun.runId === run),
    },
  ];
}

function hasOutput(v: unknown): boolean {
  if (v == null) return false;
  if (typeof v === "string") return v.trim().length > 0;
  if (typeof v === "object") return Object.values(v).some(hasOutput);
  return typeof v === "number" || typeof v === "boolean";
}

const messages = "orchestration_v2_projection_messages";
const runs = "orchestration_v2_projection_runs";
const tools = "orchestration_v2_projection_turn_items";
const answerQuery = `SELECT message_id FROM ${messages} WHERE thread_id=? AND run_id=?
  AND role='assistant' AND streaming=0 AND length(trim(json_extract(payload_json,'$.text')))>0
  ORDER BY created_at DESC, rowid DESC LIMIT 1`;

export function openSource() {
  const dir = join(
    process.env.T3CODE_HOME || join(homedir(), ".t3"),
    "userdata",
  );
  const env = readFileSync(join(dir, "environment-id"), "utf8").trim();
  if (!valid(env)) throw Error("Bad environment");
  const db = new Database(join(dir, "statev2.sqlite"), { readonly: true });
  db.run("PRAGMA query_only=ON");
  db.run("PRAGMA busy_timeout=100");
  return { db, env };
}

// Keep the answer at its source. Re-check the whole tuple before an explicit pickup.
export type RequestKey = Pick<
  Incoming,
  "source" | "target" | "message" | "run" | "from"
> & { answer?: string | null };

export function resolveAnswer(db: Database, item: RequestKey, env: string) {
  const current = db
    .query(
      `SELECT r.status, json_extract(a.payload_json,'$.text') AS text, a.message_id AS answer
    FROM ${messages} m JOIN ${runs} r ON m.run_id=r.run_id AND m.thread_id=r.thread_id
    LEFT JOIN ${messages} a ON a.run_id=r.run_id AND a.thread_id=m.thread_id
      AND r.status='completed' AND a.message_id=(${answerQuery})
    WHERE m.message_id=? AND m.thread_id=? AND m.run_id=? AND m.role='user'
      AND coalesce(json_extract(m.payload_json,'$.linkedSender.threadId'),json_extract(m.payload_json,'$.senderThreadId'))=?
      AND coalesce(json_extract(m.payload_json,'$.linkedSender.environmentId'),?)=? AND json_extract(r.payload_json,'$.userMessageId')=m.message_id
      AND json_extract(m.payload_json,'$.creationSource')='mcp'
      AND r.status IN ('completed','failed')`,
    )
    .get(
      item.target,
      item.run,
      item.message,
      item.target,
      item.run,
      item.source,
      env,
      item.from,
    ) as { status: string; text: string | null; answer: string | null } | null;
  if (current?.status === "failed" && item.answer === undefined)
    return { failed: true as const };
  if (
    !current?.text ||
    (item.answer !== undefined && current.answer !== item.answer)
  )
    throw Error("Result unavailable");
  if (!current.answer) throw Error("Missing result ID");
  return { text: current.text, answer: current.answer };
}

export function pickup(db: Database, item: Incoming, env: string) {
  const result = resolveAnswer(db, item, env);
  if (result.failed) throw Error("Result unavailable");
  return result.text;
}

// Bounded cold start. Thereafter use rowid ranges and revisit unfinished rows by primary key.
// No long read transactions: the writer must remain free to checkpoint its WAL.
export function scanner(db: Database, env: string) {
  const end = (table: string) =>
    (
      db.query(`SELECT coalesce(max(rowid),0) n FROM ${table}`).get() as {
        n: number;
      }
    ).n;
  let lastTool = Math.max(0, end(tools) - 12000),
    lastMsg = Math.max(0, end(messages) - 4000);
  const facts = new Map<string, Fact>();
  const pending = new Set<string>();
  const toolChanges =
    db.query(`SELECT turn_item_id id FROM ${tools} WHERE rowid>? AND rowid<=?
    AND type='dynamic_tool' AND json_extract(payload_json,'$.toolName') GLOB '*t3_thread_*'`);
  const toolById = db.query(
    `SELECT status,payload_json FROM ${tools} WHERE turn_item_id=?`,
  );
  const arrivals = db.query(`SELECT message_id id FROM ${messages}
    WHERE rowid>? AND rowid<=? AND role='user' AND message_id LIKE 'message:mcp:%'
    AND coalesce(json_extract(payload_json,'$.linkedSender.threadId'),json_extract(payload_json,'$.senderThreadId')) IS NOT NULL`);
  const inbound =
    db.query(`SELECT m.message_id message,m.thread_id target,m.run_id run,m.created_at created,
    coalesce(json_extract(m.payload_json,'$.linkedSender.threadId'),json_extract(m.payload_json,'$.senderThreadId')) source,
    json_extract(m.payload_json,'$.linkedSender.environmentId') as 'from', r.status,
    json_extract(r.payload_json,'$.completedAt') completed,
    json_extract(r.payload_json,'$.userMessageId')=m.message_id isPrimary
    FROM ${messages} m LEFT JOIN ${runs} r ON m.run_id=r.run_id AND m.thread_id=r.thread_id
    WHERE m.message_id=? AND m.role='user' AND json_extract(m.payload_json,'$.creationSource')='mcp'`);
  const final = db.query(answerQuery);
  const open = new Set<string>();
  let refreshAt = 0;
  return function scan(now = Date.now()) {
    const highTool = end(tools),
      highMsg = end(messages);
    if (highTool < lastTool || highMsg < lastMsg) throw Error("Source reset");
    for (const row of toolChanges.all(lastTool, highTool) as { id: string }[])
      pending.add(row.id);
    for (const id of pending) {
      const row = toolById.get(id) as {
        status: string;
        payload_json: string;
      } | null;
      if (row && !terminal.has(row.status)) continue;
      pending.delete(id);
      if (row?.status !== "completed") continue;
      try {
        for (const fact of toolFacts(JSON.parse(row.payload_json), env))
          facts.set(id + "|" + fact.run, fact);
      } catch {
        /* Unsupported provider payload: never infer delivery. */
      }
    }
    for (const row of arrivals.all(lastMsg, highMsg) as { id: string }[])
      open.add(row.id);
    // A completed turn can be rolled back or removed after we first see it.
    if (now >= refreshAt) {
      for (const f of facts.values())
        if (f.kind === "incoming") open.add(f.message);
      refreshAt = now + 300_000;
    }
    for (const id of open) {
      const row = inbound.get(id) as
        | (Incoming & {
            created: string;
            isPrimary: number;
            completed?: string;
          })
        | null;
      if (!row || Date.parse(row.created) < now - retention) {
        open.delete(id);
        facts.delete(id);
        continue;
      }
      if (!row.run || !row.status) continue;
      const { target, run, source, message, status } = row;
      const from = row.from ?? env;
      if (![target, run, source, message, status, from].every(valid)) continue;
      const result =
        status === "completed" && row.isPrimary
          ? (final.get(target, run) as { message_id: string } | null)
          : null;
      const answer = valid(result?.message_id) ? result.message_id : null;
      facts.set(id, {
        kind: "incoming",
        from,
        target,
        run,
        source,
        message,
        status,
        at: Date.parse(row.created),
        primary: !!row.isPrimary,
        ...(row.completed && Number.isFinite(Date.parse(row.completed))
          ? { completedAt: Date.parse(row.completed) }
          : {}),
        answer,
      });
      if (
        terminal.has(status) &&
        (status !== "completed" || answer || !row.isPrimary)
      )
        open.delete(id);
    }
    for (const [key, f] of facts) if (f.at < now - retention) facts.delete(key);
    lastTool = highTool;
    lastMsg = highMsg;
    return { env, at: now, facts: [...facts.values()] };
  };
}
export type Snapshot = ReturnType<ReturnType<typeof scanner>> & {
  skew?: boolean;
  recovery?: boolean;
  offered?: string[];
};

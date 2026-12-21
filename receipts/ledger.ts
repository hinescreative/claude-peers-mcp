import { createHash } from "node:crypto";
import {
  retention,
  type Snapshot,
  type Incoming,
  type Send,
  type Check,
} from "./source.ts";

export type Fleet = Map<string, Snapshot>;
export const staleAfter = 60_000;

// Correlate native send receipts and T3's receiver-side message provenance.
// A late read for a different run or a different requesting thread cannot close this one.
export function ledger(fleet: Fleet, now = Date.now()) {
  const sends = new Map<string, Send & { from: string; host: string }>();
  const arrivals = new Map<string, Incoming>();
  const checks = new Map<string, Check[]>();
  const hosts = new Map<string, string>();
  const key = (...parts: string[]) => parts.join("|");
  for (const [host, s] of fleet) {
    hosts.set(s.env, host);
    for (const f of s.facts) {
      if (f.at < now - retention || f.at > now + 60_000) continue;
      if (f.kind === "incoming") arrivals.set(key(s.env, f.message), f);
      else if (f.kind === "send")
        sends.set(key(s.env, f.env, f.message), { ...f, from: s.env, host });
      else {
        const k = key(s.env, f.source, f.env, f.target, f.run);
        const list = checks.get(k) ?? [];
        list.push(f);
        checks.set(k, list);
      }
    }
  }
  // Some providers trim tool results. A first-party MCP message in the
  // receiver's projection still identifies the send, even if the sender is offline.
  for (const [, snapshot] of fleet) {
    for (const m of snapshot.facts) {
      if (
        m.kind !== "incoming" ||
        m.at < now - retention ||
        m.at > now + 60_000
      )
        continue;
      const id = key(m.from, snapshot.env, m.message);
      if (!sends.has(id))
        sends.set(id, {
          kind: "send",
          source: m.source,
          target: m.target,
          from: m.from,
          host: hosts.get(m.from) ?? "unknown",
          message: m.message,
          env: snapshot.env,
          run: m.run,
          at: m.at,
          delivery: "observed",
        });
    }
  }
  const counts = new Map<string, number>();
  for (const s of sends.values()) {
    const k = key(s.env, s.message);
    counts.set(k, (counts.get(k) ?? 0) + 1);
  }
  const receipts = [];
  for (const [identity, s] of sends) {
    const toHost = hosts.get(s.env);
    const incoming = arrivals.get(key(s.env, s.message));
    const exact =
      incoming?.from === s.from &&
      incoming.source === s.source &&
      incoming.target === s.target &&
      incoming.run === s.run
        ? incoming
        : null;
    const evidence = (
      checks.get(key(s.from, s.source, s.env, s.target, s.run)) ?? []
    ).filter((c) => c.at >= s.at);
    const waits = evidence
      .filter((c) => c.kind === "wait")
      .sort((a, b) => a.at - b.at);
    const timeout = waits.some((c) => c.timeout);
    const status = exact?.status ?? waits.at(-1)?.status ?? "unknown";
    const ambiguous =
      counts.get(key(s.env, s.message)) !== 1 ||
      s.delivery === "steered" ||
      (exact && !exact.primary);
    const read =
      exact?.answer &&
      evidence.some(
        (c) => c.kind === "read" && c.answers?.includes(exact.answer!),
      );
    const freshTarget = !!toHost && now - fleet.get(toHost)!.at < staleAfter;
    const freshSource = now - (fleet.get(s.host)?.at ?? 0) < staleAfter;
    const intent = waits.length || s.expectsOutput ? "requested" : "unknown";
    const attempted =
      !!exact?.completedAt &&
      (checks.get(key(s.from, s.source, s.env, s.target, "*")) ?? []).some(
        (c) => c.kind === "attempt" && c.at >= exact.completedAt!,
      );
    let state: string;
    if (ambiguous || (incoming && !exact)) state = "unconfirmed";
    else if (
      ["failed", "cancelled", "interrupted", "rolled_back"].includes(status)
    )
      state = "failed";
    else if (read || waits.some((c) => c.output)) state = "received";
    else if (!freshTarget) state = "unconfirmed";
    else if (exact?.answer) state = "available";
    else if (status === "completed") state = "unconfirmed";
    else if (waits.at(-1)?.timeout) state = "timed_out";
    else if (waits.length) state = "waiting";
    else if (exact) state = "running";
    else state = "sent";
    const id = createHash("sha256").update(identity).digest("hex").slice(0, 20);
    receipts.push({
      id,
      offered: fleet.get(s.host)?.offered?.includes(id) ?? false,
      at: s.at,
      from: s.from,
      source: s.source,
      host: s.host,
      env: s.env,
      target: s.target,
      toHost,
      run: s.run,
      state,
      status,
      delivery: s.delivery,
      intent,
      attempted,
      freshSource,
      waits: waits.length,
      timeout,
      // Private pickup handle. Omit from HTTP responses.
      handle:
        freshTarget && exact?.answer && !ambiguous && status === "completed"
          ? exact
          : null,
    });
  }
  return receipts.sort((a, b) => b.at - a.at);
}

export function publicReport(
  fleet: Fleet,
  expected: string[],
  now = Date.now(),
) {
  return {
    at: now,
    hosts: expected.map((host) => ({
      host,
      seen: fleet.get(host)?.at ?? null,
      skew: fleet.get(host)?.skew ?? false,
      recovery: fleet.get(host)?.recovery ?? false,
    })),
    receipts: ledger(fleet, now).map(({ handle, ...r }) => r),
  };
}

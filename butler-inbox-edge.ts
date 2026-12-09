#!/usr/bin/env bun
// A hosted claude-peers edge, like grok-edge.ts; no sender, agent, or second registry.
import { readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { Mailbox, requireEnv, runHostedInbox } from "./shared/hosted-inbox.ts";

export { Mailbox };
export const PEER_ID = "butler-inbox";
export const SUMMARY = "Hosted inbox for the 🎩 Butler (Wes's soft inbox). Send reports, progress and quick-save requests here; the Butler drains it when it wakes.";
const BELL_EVERY = 300_000;
const stamp = () => new Date().toLocaleString("en-US", { timeZone: "America/Chicago", hour12: true });
const log = (s: string) => console.log(`[${stamp()}] [butler-inbox] ${s}`);

export function hasUnsafeUnixMode(mode: number): boolean {
  return (mode & 0o077) !== 0;
}

// Persist the attempt time too: a failed HTTP request must not hammer T3.
export async function ringDoorbell(mail: Mailbox, state: string, now = Date.now(), post = fetch, report = log) {
  if (!mail.unread().length) return;
  if (now - Number(mail.get("bell.last_attempt") ?? 0) < BELL_EVERY) return;
  const path = join(state, "doorbell");
  let hook: string;
  try {
    if (process.platform !== "win32" && hasUnsafeUnixMode(statSync(path).mode)) throw new Error("unsafe permissions");
    hook = readFileSync(path, "utf8").trim();
  } catch (e: any) {
    // Log once per five-minute window; keep checking for a newly installed file.
    if (now - Number(mail.get("bell.last_missing") ?? 0) >= BELL_EVERY) {
      report(e.code === "ENOENT" ? "no doorbell path" : "doorbell file unavailable or not mode 600");
      mail.set("bell.last_missing", String(now));
    }
    return;
  }
  if (!/^\/api\/hooks\/[A-Za-z0-9_.%-]+\/[A-Za-z0-9_.%-]+$/.test(hook)) {
    report("invalid doorbell path");
    return;
  }
  mail.set("bell.last_attempt", String(now));
  try {
    const res = await post(`http://100.103.170.84:3773${hook}`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: '{"doorbell":true}', redirect: "error", signal: AbortSignal.timeout(10_000),
    });
    report(res.ok ? `doorbell rang (${res.status})` : `doorbell failed (HTTP ${res.status})`);
  } catch {
    report("doorbell failed (network/timeout)"); // Never log a URL containing the hook token.
  }
}

export async function start() {
  const token = requireEnv("CLAUDE_PEERS_TOKEN");
  const brokerURL = (process.env.CLAUDE_PEERS_BROKER_URL ?? "http://100.108.57.10:7899").replace(/\/$/, "");
  const serverCfg = {
    hostname: process.env.BUTLER_INBOX_HOST ?? "100.108.57.10", port: Number(process.env.BUTLER_INBOX_PORT ?? 8794),
  };
  const hostMeta = {
      pid: process.pid, cwd: process.cwd(), git_root: null, tty: null, machine: "theoldone",
  };
  return runHostedInbox({
    peerId: PEER_ID,
    nickname: "Butler inbox",
    summary: SUMMARY,
    serverName: "butler-inbox-edge",
    defaultStateSubdir: ".local/state/butler-inbox",
    stateEnvVar: "BUTLER_INBOX_STATE",
    host: serverCfg.hostname,
    port: serverCfg.port,
    machine: hostMeta.machine,
    brokerUrl: brokerURL,
    token,
    checkDescription: "Read durable unread Butler mail without marking it read.",
    ring: (mail, state) => ringDoorbell(mail, state),
    logPrefix: "butler-inbox",
  });
}

if (import.meta.main) start().catch(() => { log("fatal startup error (check broker access and lease state)"); process.exit(1); });

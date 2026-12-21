import { readFileSync } from "node:fs";
import { join } from "node:path";
import { userHome } from "./core.ts";

// Only the explicitly managed entry owns T3. A CLI launched outside T3
// always publishes. No PID election, sleep, stale lock or startup ordering.
export function isPublisher(
  env: NodeJS.ProcessEnv = process.env,
  configured = hasManagedEntry,
): boolean {
  if (
    !env.T3CODE_THREAD_ID ||
    env.PEERS_T3_MANAGED === "1" ||
    env.CLAUDE_PEER_ID ||
    env.CODEX_PEER_ID
  )
    return true;
  return !configured();
}

function hasManagedEntry() {
  try {
    const path = join(
      process.env.T3CODE_HOME || join(userHome(), ".t3"),
      "userdata",
      "settings.json",
    );
    const entry = JSON.parse(readFileSync(path, "utf8")).mcpServers?.[
      "claude-peers"
    ];
    return managedEntry(entry);
  } catch {
    return false;
  }
}

export function managedEntry(entry: any): boolean {
  const env = entry?.transport?.env;
  return (
    entry?.enabled === true &&
    (Array.isArray(env)
      ? env.some((v) => v?.name === "PEERS_T3_MANAGED" && v.value === "1")
      : env?.PEERS_T3_MANAGED === "1")
  );
}

export function threadAddress() {
  const source = process.env.T3CODE_THREAD_ID;
  if (!source) return;
  try {
    const from = readFileSync(
      join(
        process.env.T3CODE_HOME || join(userHome(), ".t3"),
        "userdata",
        "environment-id",
      ),
      "utf8",
    ).trim();
    return { source, from };
  } catch {
    return;
  }
}

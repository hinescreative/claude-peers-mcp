import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import type { publicReport } from "./ledger.ts";

type Report = ReturnType<typeof publicReport>;

export async function readReport(): Promise<Report> {
  const file = join(homedir(), ".local/state/claude-peers/t3-receipts.json");
  const report = JSON.parse(await readFile(file, "utf8"));
  const age = Date.now() - report.at;
  if (!(age >= -60_000 && age < 90_000)) throw Error("stale");
  return report;
}

export function inbox(report: Report, from: string, source: string) {
  return report.receipts
    .filter(
      (r) =>
        r.from === from &&
        r.source === source &&
        ["available", "failed", "timed_out"].includes(r.state),
    )
    .slice(0, 10)
    .map((r) => ({
      id: r.id,
      state: r.state,
      environmentId: r.env,
      threadId: r.target,
      runId: r.run,
    }));
}

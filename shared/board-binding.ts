import { mkdirSync, writeFileSync, renameSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { homedir } from 'node:os';

// The actual MCP server publishes its own identity. Shell/wrapper PIDs never enter this contract.
export function boardBindingReceipt(session: string | undefined, instance: string,
  peer: string | null, home = homedir()): void {
  if (!session || !/^[0-9a-f]{8}-[0-9a-f-]{27}$/i.test(session) || !/^[a-zA-Z0-9_-]{8,200}$/.test(instance)) return;
  const dir = join(home, '.claude-peers', 'bindings', session);
  const path = join(dir, instance + '.json');
  if (!peer) { rmSync(path, { force: true }); return; }
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const temp = path + '.tmp';
  writeFileSync(temp, JSON.stringify({ version: 1, session_id: session, peer_id: peer, peer_instance: instance,
    producer: 'claude-peers/server' }) + '\n', { mode: 0o600 });
  renameSync(temp, path);
}

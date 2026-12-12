# T3 replies

Keep using native T3 tools. The observer reads T3’s local SQLite projections in read-only mode and sends only identifiers, timestamps and state to the dashboard host. No hooks, tool wrappers or T3 database writes. A collector or broker outage does not block T3.

## Use

- In Mission Control, open **T3 Replies** (key 5 or `/#receipts`). The two links open the original requester and target. Search by host, thread, run or receipt ID.
- **Available** means T3 recorded a completed primary run and an assistant answer. The sender may already have seen it. **Verified read** requires a full matching final message in a native read, or a completed wait returning structured output. A timeout alone never triggers a resend. A steer, missing host or conflicting attribution can leave a request unconfirmed.
- On the requesting thread, `check_messages` includes up to ten recent available, failed or timed-out requests when T3 supplies its thread ID. Use native T3 read for the matching run. These pointers never require Peers acknowledgement. With providers that trim tool results, a pointer may remain for the rest of the window.
- From the collector account, with the same host environment as the service, run `bun receipts/collect.ts list` or `bun receipts/collect.ts pickup <receipt-id>`. Pickup verifies the source, target, primary request, run and latest answer again. Only this explicit operator action returns text. Redirect it only to a trusted destination. It neither wakes a thread nor asserts that the requesting agent read it.
- External work goes through the existing authenticated lead-wake edge where enabled. A request may start an idle route or queue behind an active run. A reply or notification stays in mail. Enabling the observer does not enable external routes. No automatic pushes or wake retries on a missing read.

## Install one collector

Use the same user as the dashboard and broker. The default host is `local`. For a fleet, set `PEERS_T3_HOSTS` to comma-separated trusted fssh aliases including `local`, and `PEERS_T3_WINDOWS` to the Windows subset in `~/.config/claude-peers/receipts.env`. No tokens are needed. The systemd user unit in `systemd/claude-peers-t3-receipts.service` assumes this checkout under `~/mcp-servers/`. Each remote reader runs via fssh with an in-memory Bun bundle, using `.bun/bin/bun` on Unix and `bun` on Windows. No separate installs. Readers stop on pipe closure.

Run `bun receipts/collect.ts list` first. Install and start the user unit, then check the reader count. The service atomically replaces `~/.local/state/claude-peers/t3-receipts.json` with mode 0600. The dashboard serves metadata under its existing access policy. Keep it private. The authenticated broker inbox filters by address for convenience, not identity verification. Never put answer text in this feed.

## Limits and rollback

- Up to 24 hours of activity. On startup, each reader examines up to the newest 12,000 turn rows and 4,000 message rows by row ID. It revisits open work every 15 seconds. Stale readers are marked after one minute. Responses absent from a provider's projection cannot be reconstructed from logs alone.
- This uses T3’s private v2 projection schema. Reader errors are isolated and retried independently. Stop the user service to disconnect readers. The snapshot expires after 90 seconds. No T3 rollback or broker database migration is needed.
- T3 launches that inherit two MCP entries elect one tool publisher per parent, thread and broker. The redundant stdio server exposes no tools or channel and does not register. Standalone sessions and explicit identities are unchanged. Existing sessions take the change on their next launch.

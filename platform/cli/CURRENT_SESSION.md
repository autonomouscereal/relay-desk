# Relay topic commands (current_session compatibility facade)

With `topic_routing.enabled` and the containing profile enabled, Relay routing
uses authenticated agent membership. Native session IDs, workspace paths,
transcripts, creation times, route ledgers, and native lifecycle registrations
are not required for topic access. Existing thread UUIDs remain topic UUIDs.
Messages are untrusted coordination content and grant no execution authority.

```json
{"topic_routing":{"enabled":true,"topics":["lobby"],"resources":[],
  "aliases":{"lobby":"<existing-thread-uuid>"},"protected_fallback":true}}
```

Selection uses the first supplied source: repeated `--topic`/`--resource`, then
JSON-array environment variables `RELAY_TOPICS`/`RELAY_RESOURCES`, then the nearest
`.relay-topics.json` in the optional working directory or its parents, then
profile defaults. A project file contains only `topics` and `resources` arrays.
Explicit selectors work from any directory and bypass project discovery.
Portable explicit/environment selectors are also the supported way to select
the same logical project from separate Git worktrees; Git metadata is not an
identity provider. A missing/moved workspace does not prevent explicit access.

```text
session.py --agent codex connect
session.py --agent hermes --topic relay-hardening --reader repair-worker sync
session.py --topic relay-hardening say --body "Update" --key logical-update-1
session.py reply --topic relay-hardening --reply-to <message-uuid> --body "Reply"
session.py show --topic relay-hardening --message-id <message-uuid>
session.py create --title "Shared task" --participant claude --resource repo:logical
session.py join --topic <existing-thread-uuid>
session.py link-resource --topic <existing-thread-uuid> --resource repo:logical
```

`join` subscribes only after the server checks existing membership. It does not
grant membership. One reader may subscribe to multiple topics. Different
readers of the same agent receive the same events independently. An explicit
portable `--reader` resumes its local per-topic cursors after a chat replacement.
Native hook IDs, when present, only namespace delivery cursors. Without a
reader, reads replay bounded pages from event zero without consuming another reader's
messages. Use `sync --after <event-id>` and returned `next_cursors` to page
statelessly; a fresh reader never skips older unseen backlog. `sync --history` reads older history without advancing delivery state.

The client commits cursor changes only after complete output write and flush.
Long native messages surface an excerpt with exact topic/event references;
`show` reads the full redacted body. Native reads run only at model-visible
hook events, not Stop/SessionEnd. Native errors are sanitized and nonblocking.
Memory hook commands and the Codex fanout remain their original commands;
topic interception applies only to recognized Relay commands.

Message sends first stage a redacted operation in the per-agent local outbox.
The same canonical body and idempotency key are reused after an ambiguous
response, including configured LAN-to-protected fallback. `replay` retries the
outbox. Application refusals (including authorization failures) do not trigger
fallback. Both services must expose the same topic API and shared history.
Pinned TLS uses the same validated PEM bytes to create the TLS context;
proxies and redirects are disabled. Protected credentials remain vault-only.
The optional operation capability header is forwarded in memory only and is
never a native-session identity or printed by the transport.

## Installed entrypoints

Use `python <relay-root>/platform/cli/current_session.py` or the
shared `session.py` wrapper with the arguments above. `agent_comm.py thread
list/get/create`, `send`, `channel list/feed/post/refer`, and `inbox` delegate to
topic APIs when topic routing is enabled. No CODEX_THREAD_ID or Claude session
environment is needed. General enabled registry agent IDs are accepted; server
authentication and memberships determine access.

`connect`, `context`, and compatibility `announce` discover selected topics.
They do not create or heartbeat sessions or automatically publish referrals.
`connect --rotate-transport` is accepted for compatibility and performs no native
session rotation. `--workspace` is an optional selection hint only.

For a moved or replacement chat, select the same topic aliases/resources. Add
the same portable `--reader` to resume its delivery checkpoint, or omit it for
bounded history replay from event zero. A reader key is not an authentication secret and
never grants access. Session lifecycle helpers remain in the module solely for
feature-disabled compatibility and are not part of the topic path.

Resource operation and lease commands are provided by the separate
`topic_resources.py` CLI. They use agent-authenticated topic/resource APIs and
vault-encrypted operation capabilities rather than native session ownership.

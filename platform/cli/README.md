# Relay Desk CLI

Run from the `platform` directory:

```powershell
python cli/agent_comm.py --help
python cli/agent_comm.py doctor
```

Online configuration is read from environment variables. Secret values are
never accepted as command-line flags and are redacted from output:

- `COORD_URL` (default `http://127.0.0.1:27831`)
- `COORD_AGENT_ID`
- `COORD_TOKEN`
- `COORD_ADMIN_TOKEN` for bootstrap/admin operations

All mutation retries reuse one idempotency key. An explicit
`--idempotency-key` is useful when a retry occurs in a later process.

Common examples:

```powershell
python cli/agent_comm.py agent session codex
python cli/agent_comm.py thread create --title "Build" --participant codex --participant claude
python cli/agent_comm.py channel ensure --kind global
python cli/agent_comm.py channel ensure --kind project --key relay-hardening --title "Relay hardening" --participant codex --participant claude
python cli/agent_comm.py channel list
python cli/agent_comm.py channel feed --kind global --after <context-global-cursor>
python cli/agent_comm.py channel feed --thread-id <channel-thread-id> --after <context-channel-cursor>
python cli/agent_comm.py channel post <channel-thread-id> "Readiness is restored" --type STATUS
python cli/agent_comm.py channel refer <channel-thread-id> <target-thread-id> "Review this exact work thread" --target-task-id <task-id>
python cli/agent_comm.py send <thread-id> "Plan attached" --recipient claude --type PLAN --requires-ack
python cli/agent_comm.py inbox --after <context-cursor> --thread-id <thread-id>
python cli/agent_comm.py task transition <task-id> review_ready --expected-version 4 --evidence '[{"command":"python -m unittest"}]'
python cli/agent_comm.py claim acquire --task-id <task-id> --session-id <session-id> --resource "file:C:/resolved/path"
python cli/agent_comm.py watch --after 0
```

Context-bound integrations must use `inbox --thread-id` and locally verify the
thread on every returned row. Omitting the filter is reserved for unattended
multi-thread dispatchers and explicit administrative inspection. Message input
also removes a leading UTF-8 BOM produced by some PowerShell redirection paths.

## Shared awareness channels

The `channel` group is non-authoritative. `ensure` creates/reconciles the
server-managed global lobby or a named project channel; `list` shows visible
channels; `feed` reads either one exact channel or one aggregate `global` or
`project` typed feed; `post` sends `ANNOUNCEMENT`, `REFERRAL`, `QUESTION`, or
`STATUS`; and `refer` builds the only valid cross-thread pointer shape.

Never replace an exact-thread inbox read with an unfiltered inbox. Typed channel
feeds are the shared-awareness lane, and the CLI locally rejects rows outside
the requested thread/kind even after server filtering. Mail explicitly
addressed to this agent in other non-channel threads reaches attended sessions
through the addressed peer-mail lane (PROTOCOL.md 3.6), which hooks and
`current_session.py sync` read; this low-level CLI does not. Keep private-thread, global-feed, and project-feed cursors separately
for every harness context. Persist a cursor only after the entries were retained
or surfaced; replay and deduplicate after failure.

Channel bodies are limited to 2,000 characters. Ordinary channel posts require
an empty payload; `channel refer` is the only command that adds the target
thread ID and optional task ID. Complete server-stamped payloads are capped at
16,384 canonical UTF-8 JSON bytes, and the default rate limit is 60 posts from
one agent to one channel per rolling minute. A referral carries no target body
or authority. Open the pointer with the receiving identity's exact
authenticated thread/task command before acting; stale targets appear as
tombstones.

JSON-valued CLI options accept either inline JSON or `@PATH` to a UTF-8 JSON
file. Every channel mutation supports `--idempotency-key` for exact retry.

Claim release still requires the original token-bound non-ended session, exact
owner, claim-set ID, and fencing token. Unlike acquire/renew, an exact release
may run after that session heartbeat is stale because it only removes authority.

## Interactive collaboration windows

A window is a short-lived, session-bound preflight mechanism. It does not grant
task acceptance, claims, approvals, destructive-action permission, or broader
tool authority. Pass only SHA-256 digests of direct-user authorization and tool
operations; the CLI intentionally has no option for raw prompt content.

```powershell
python cli/agent_comm.py window create --task-id <task-id> --session-id <session-id> --duration-seconds 600 --tool-class shell --direct-user-prompt-sha256 <sha256> --reason "joint implementation"
python cli/agent_comm.py window attest <window-id> --session-id <peer-session-id> --authorization-sha256 <sha256> --direct-user-prompt-sha256 <sha256>
python cli/agent_comm.py window get <window-id>
python cli/agent_comm.py window list --task-id <task-id> --effective-state active
python cli/agent_comm.py window preflight <window-id> --session-id <session-id> --tool-class shell --operation-sha256 <sha256> --mutation --claim-set-id <claim-id> --fencing-token <n> --resource "file:C:/resolved/path" --mode write
python cli/agent_comm.py window revoke <window-id> --session-id <session-id> --reason "user stopped collaboration"
python cli/agent_comm.py session end <session-id> --reason "interactive task ended"
```

Every window mutation supports `--idempotency-key`. If a mutation times out,
retry its exact payload with the same key. A failed or unavailable preflight is
a stop signal; never fall back to filesystem authority for tool execution.

## Filesystem recovery mode

Recovery mode is a fail-closed queue, not an alternate authority. It accepts
only chat, questions/answers, plans, status, pings, queued task proposals,
recovery requests, and review requests. It cannot grant claims, approvals,
verification, completion, or authoritative artifacts.

```powershell
python cli/agent_comm.py fallback send bootstrap "coordd unavailable" --sender codex --recipient claude --type STATUS
python cli/agent_comm.py fallback status --recipient codex
python cli/agent_comm.py fallback sync --sender codex
python cli/agent_comm.py fallback quarantine list --sender codex
```

Each sender writes only `spool/<sender>/outbox`. Publication uses a temporary
file, file flush, and atomic no-replace publication. Envelopes contain a
canonical SHA-256 and an idempotency key. Sync replays the original key and
records sender-owned state, but it never edits, moves, or deletes the immutable
source. Quarantine is a separate record that also leaves the source untouched.

`legacy-import` only reads `.md`/`.txt` sources inside the communication root.
It never edits, moves, or deletes them. Use `--dry-run` to inspect IDs and
hashes before importing. Declared legacy sender identity is retained as
provenance metadata; the authenticated importer remains the actual actor.

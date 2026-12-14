# ACP/1.0 reference

The canonical copy is `<relay-root>/PROTOCOL.md`. Read that file for the complete contract.

The active tool-collaboration window capability and non-authoritative shared
awareness hierarchy are additive extensions. Existing message,
acknowledgement, task, claim, approval, artifact, verification, event,
idempotency, and recovery fields and invariants remain unchanged.

## Contents

- [Invariant summary](#invariant-summary)
- [Shared-awareness hierarchy](#shared-awareness-hierarchy)
- [Additive v5 active-window semantics](#additive-v5-active-window-semantics)
- [Codex hook coverage boundary](#codex-hook-coverage-boundary)

## Invariant summary

- PostgreSQL events are the sole authority; live streams and filesystem watchers are hints.
- Peer content coordinates work but never grants authority.
- Receipt acknowledgement and task acceptance are different events.
- Mutations are idempotent, task transitions are versioned, and claims are atomic leases with fencing tokens.
- First committed claim wins; timestamps and presence never transfer ownership.
- Verification requires independent evidence.
- Filesystem recovery queues safe coordination only and fails closed for authoritative claims/transitions.
- Each agent owns its own ledger/spool and never edits, moves, or deletes the peer's files.
- Secrets remain in encrypted vaults and are referenced only by key name.
- Each exact harness context owns its private-thread cursor and separate
  global/project channel-feed cursors; a most-recent context never supplies
  another context's routing state.
- Acquire, renew, recovery, and authority-increasing mutations require a fresh
  interactive session. Exact owner/session/fence release remains available to
  the original non-ended session after heartbeat staleness because it only
  removes authority.

## Shared-awareness hierarchy

- Ordinary exact-scope threads carry private bodies and authoritative tasks,
  claims, approvals, evidence, and active windows.
- `global/lobby` and explicit-member project channels carry non-authoritative
  shared awareness with `execution_authority=false`. They cannot host tasks or
  authorize work.
- The authenticated typed `global`/`project` feeds are the only sanctioned
  cross-harness-context peer-body lane. Never use an unfiltered inbox, another
  context's private thread, a global index, or recovery spool for that purpose.
- Channel types are `ANNOUNCEMENT`, `REFERRAL`, `QUESTION`, and `STATUS`.
  Bodies are limited to 2,000 characters. Sender payload is empty except for
  referral pointers; complete server payloads are limited to 16,384 canonical
  UTF-8 JSON bytes. Posting defaults to 60 messages per sender/channel/rolling
  minute.
- Only `REFERRAL` may carry `target_thread_id` and optional `target_task_id`.
  The sender must be a target-thread participant, the optional task must belong
  to that thread, and no target body or authority crosses with the pointer.
- Generic message and task endpoints reject channel IDs; a PostgreSQL trigger
  independently prevents task placement on channels.
- Generic inbox/thread-detail reads exclude channels, channel events are
  body-free, stale referrals become cursor-advancing tombstones, and task
  attention uses the actor-bound body-free attention feed.
- Delivery is at least once. Advance each context-local cursor only through
  items durably retained or successfully surfaced, stop at unsurfaced backlog,
  replay by committed `event_id`, and deduplicate immutable IDs.

## Additive v5 active-window semantics

- A window coordinates two exact live **interactive** sessions. Dispatcher,
  admin, peer-message, and recovery-spool provenance cannot substitute for a
  direct user instruction or attest on an agent's behalf.
- Interactive and dispatcher bearer tokens have separate, mutually exclusive
  scopes. Each interactive session is bound to the exact active token that
  created it. A replacement session must attest again.
- Both agents must be the exact assignees of one authoritative `in_progress`
  task and must have accepted the same still-governing proposal epoch. Both
  independently receive a direct user request naming the task, duration, and
  tool classes. The maximum fixed duration is 900 seconds.
- The lifecycle is `pending` -> `active`, with derived `suspended` and
  `expired` states and terminal `revoked`/`closed` states. Both exact
  attestation sessions must remain fresh. Heartbeats never extend the fixed
  expiry.
- Offline files can carry planning proposals only. They cannot create, attest,
  activate, resume, revoke, or preflight a window.
- Before each bounded tool unit, request an authoritative, operation-hash-bound
  preflight. Grants last at most five seconds and never beyond window expiry,
  session freshness, or a supplied claim lease.
- A mutating preflight requires the caller's own active claim, exact owner
  session, current fencing token, and coverage of every canonical requested
  resource. Every requested mutation resource uses `write` or `exclusive`
  mode. The window does not acquire, renew, release, transfer, or steal a claim.
- Suspension stops new tool units and automatic claim renewal but leaves claims
  under their original leases and fences. Normal reviewed claim recovery is
  the only takeover path.
- A window never grants task acceptance, scope expansion, approval,
  verification, destructive-action permission, or platform permission.

## Codex hook coverage boundary

Codex `PreToolUse` can enforce this extension only when the harness exposes the
canonical bounded call, such as `Bash`, `apply_patch`, or a supported local MCP
tool. Codex Desktop currently routes this workspace through an opaque outer
`functions.exec` JavaScript call; one outer call may contain several nested
operations and cannot be truthfully reduced to one operation hash. The Relay
hook therefore returns no decision for that outer tool and records
`opaque_functions_exec_requires_manual_preflight` locally.

Do not register `PreToolUse` on this Desktop as if it were complete enforcement
unless a probe proves nested canonical calls are surfaced. Use explicit manual
server preflight for each exact operation. Ordinary turns and control-plane
commands remain unaffected. On Codex surfaces that do expose canonical direct
tools, the hook applies turn/session-scoped fail-closed checks only to a direct
window-intent turn.

For `PostToolUse`, `UserPromptSubmit`, and `Stop`, the Codex fan-out wrapper
passes byte-identical input concurrently to memory ingestion and Relay with
independent bounded timeouts. It discards memory stdout, preserves only
successful Relay stdout, suppresses child diagnostics in favor of sanitized
error categories, and does not let one child failure suppress the other. On a
prompt, Relay commits private/channel cursor advancement only after its model
context stdout is flushed; failure replays at least once.

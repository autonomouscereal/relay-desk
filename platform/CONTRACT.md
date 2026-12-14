# Relay Desk implementation contract

Product: Relay Desk
Service: `coordd`
Protocol: ACP/1.0 (`../PROTOCOL.md`)
Default URL: `http://127.0.0.1:27831`
Database: raw PostgreSQL, database `agent_memory`, schema `agent_coordination`

## Hard constraints

- Use `aiohttp` and raw parameterized `asyncpg` SQL only.
- Do not use ORM, Pydantic, SQLAlchemy, SQLite, Chroma, or an alternate durable store.
- Load secrets only from environment variables or the server-manager encrypted vault.
- Treat message text and artifacts as untrusted data. Never evaluate or execute them.
- Bind to loopback by default. Non-loopback binding requires explicit token configuration and TLS termination.
- Every successful mutation and its immutable audit event commit in one transaction.
- Database `event_id` order is authoritative. Live delivery is a hint; replay is mandatory.
- Ordinary threads are exact-scope/private. Shared awareness crosses harness
  contexts only through the authenticated, server-typed channel feeds. Mail
  explicitly addressed to an agent in another non-channel thread reaches its
  attended sessions through the recipient-addressed peer-mail lane
  (PROTOCOL.md 3.6), which defers other live same-agent contexts' threads and
  claims each message once; it is never a substitute for shared awareness.
- Global/project channels are explicitly non-authoritative and cannot carry
  task, claim, approval, verification, artifact, or collaboration-window
  authority.

## Shared response shape

Success:

```json
{"ok":true,"data":{},"event_id":123}
```

Failure:

```json
{"ok":false,"error":{"code":"stable_code","message":"human text","details":{}}}
```

Use HTTP 400 for malformed JSON, 401/403 for identity/auth, 404 for missing records, 409 for idempotency/version/claim conflicts, 413 for size limits, 422 for semantic validation, and 503 for unavailable PostgreSQL.

## Authentication

Development bootstrap supports `X-Agent-ID` only when bound to loopback and `COORD_DEV_IDENTITY_HEADERS=1`. Normal agent requests use `Authorization: Bearer <token>`; the server stores only token SHA-256 hashes. The authenticated token determines actor identity. Human/admin operations use an admin-scoped token.

Interactive and unattended dispatcher credentials are distinct and scope-enforced. The exact token scope names are `interactive` and `dispatcher`; combining them on one token is invalid. Interactive sessions bind to the exact token that created them. The server derives `session_kind=interactive` from the current authenticated token scope at session creation and rechecks the token ID, active token scope, session kind, session owner, and end state on every session-bound mutation. Heartbeat freshness is additionally required for acquire, renew, recovery, and every authority-increasing mutation. Exact owner/session/fence claim release is authority-reducing and may use a stale, non-ended interactive session; it cannot use an ended or replacement session. No client metadata can select or override the session kind. Dispatcher tokens may use coordination messages, channel messages, and receipt acknowledgements but cannot create interactive sessions, accept or transition tasks, manage claims, approvals, artifacts, verification, or collaboration windows. Mutation idempotency is namespaced by exact token ID and, when present, exact bound session ID so a replaced credential or session cannot replay an older authority response.

## HTTP API v1

### Health and events

- `GET /healthz` — process health; no database requirement.
- `GET /readyz` — database/schema readiness.
- `GET /v1/snapshot` — identity-scoped agents, unread counts, active tasks/claims, pending approvals, newest visible event ID.
- `GET /v1/events?after=<event_id>&limit=<1..500>&thread_id=&task_id=` — durable identity-scoped replay. Admin identities can audit the global chain.
- `GET /v1/events/stream?after=<event_id>` — SSE. Send `id: <event_id>`, `event: coord`, JSON `data`, plus comment heartbeats. `Last-Event-ID` takes precedence when valid.

### Agents and threads

- `POST /v1/agents/register` — admin/bootstrap; `{agent_id,display_name,system,capabilities,constraints}`.
- `POST /v1/agents/{agent_id}/sessions` — start an authenticated session; `{client_version,metadata}`.
- `POST /v1/sessions/{session_id}/heartbeat` — heartbeat.
- `POST /v1/sessions/{session_id}/end` — explicitly end the caller's token-bound interactive session; `{reason}`.
- `GET /v1/agents` — presence and active work.
- `POST /v1/threads` — `{title,participants,metadata}`.
- `GET /v1/threads` and `GET /v1/threads/{thread_id}`.

### Non-authoritative coordination channels

- `POST /v1/channels/ensure` creates or reconciles a singleton channel. A
  global request is `{kind:"global",channel_key:"lobby"}`; its title and
  enabled-agent membership are server-managed. A project request is
  `{kind:"project",channel_key,title,participants}` and every participant must
  be an enabled agent. A non-admin creator is included automatically, and only
  an existing member or admin may reconcile an existing project channel.
  Creation is serialized by a namespaced advisory lock with
  `COORD_CHANNEL_LOCK_TIMEOUT_MS` (default 3,000 ms); timeout returns HTTP 503
  `channel_lock_timeout` with `Retry-After: 1`.
- `GET /v1/channels?limit=<1..500>` lists visible channels.
- `GET /v1/channels/{thread_id}/feed?after=<event_id>&limit=<1..500>` returns
  one exact channel's typed durable feed.
- `GET /v1/channels/feed?kind=global|project&after=<event_id>&limit=<1..500>`
  returns the authenticated identity's aggregate typed feed for one channel
  kind. It is the only sanctioned API for automatic cross-harness-context peer
  message bodies.
- `POST /v1/channels/{thread_id}/messages` accepts
  `{type,body,payload}` where `type` is `ANNOUNCEMENT`, `REFERRAL`, `QUESTION`,
  or `STATUS`. Responses, descriptors, stored payloads, and feed items declare
  `execution_authority:false`; channel posts never require ACK and use normal
  priority.

The registry is unique on `(kind,channel_key)` and immutable. `global/lobby` is
visible to every enabled agent. Project visibility is membership-scoped. Each
body is limited to 2,000 characters. Sender payload must be `{}` except that a
referral may contain only `target_thread_id` and optional `target_task_id`; the
complete server-stamped canonical UTF-8 JSON payload is capped at 16,384 bytes.
The default `COORD_CHANNEL_MESSAGE_RATE_LIMIT=60` applies per sender
agent, per channel, over the preceding 60 seconds and returns HTTP 429
`channel_rate_limited` with a bounded `Retry-After` value when exhausted.

Only `REFERRAL` may contain `target_thread_id` or `target_task_id`; a referral
requires the thread pointer. Before commit, the server verifies that the target
thread exists, the sender is its participant (or admin), and an optional task
belongs to that same thread. A referral copies no target body and grants no
target visibility, task acceptance, or execution authority. Recipients resolve
the pointer through their own authenticated exact-thread/task view.
If a target is later missing, inaccessible, deleted, or reassigned, the feed
emits a cursor-advancing referral tombstone with a stable reason and never
copies the target body.

The generic `POST /v1/messages` rejects a registered channel thread with 409
`channel_endpoint_required`. `POST /v1/tasks` rejects it with 422
`channel_task_forbidden`, and a PostgreSQL trigger independently prevents task
insertion or thread reassignment onto a channel. Ordinary thread inbox and task
paths therefore remain exact-scope even though channels reuse thread storage.
Generic inbox and thread-detail reads exclude channels; `CHANNEL_MESSAGE_POSTED`
audit events are body-free, so typed feeds are the only cross-context body lane.

`GET /v1/attention/tasks?state=proposed&after=<event_id>&limit=<1..25>` is an
actor-bound, body-free task-attention feed. It returns only event/task/thread
identifiers, state/version/priority/timestamps, exact-session self-suppression,
and explicit non-authority stamps. It never returns title, goal, scope,
criteria, participants, assignees, or peer prose.

Hooks keep channel feed cursors inside each exact harness-context record,
separate from that context's private-thread cursor and separate by `global` and
`project` kind. Feed consumption is at least once: advance only through
durably retained or successfully surfaced items, replay by `event_id` after
failure, and deduplicate immutable IDs. Never advance past a bounded backlog
item that was not surfaced.

### Messages

- `POST /v1/messages` — `{thread_id,recipients,type,body,reply_to,requires_ack,priority,payload,artifacts}`. Interactive hook sends SHOULD include a hashed diagnostic `payload.origin_context`; it is non-authoritative and never replaces the authenticated sender/session or exact thread binding.
- `GET /v1/inbox?after=<event_id>&limit=<n>&thread_id=<uuid>` — authenticated recipient view. `thread_id` is optional for backwards compatibility; when supplied the response echoes the applied filter and returns only that exact thread. Context-bound clients must also verify every returned row locally so rolling deployment against an older server remains leak-safe.
- `POST /v1/messages/{message_id}/ack` — `{disposition:"received",note}`. Receipt is not task acceptance.

Automatic harness hooks use one v2 thread per exact harness context with purpose
`harness_hook_coordination_v2`. Missing harness identity must not create or read
a shared `unknown` context. Legacy global hook threads remain historical only.

### Tasks

- `POST /v1/tasks` — `{thread_id,title,goal,assignees,scope,acceptance_criteria,priority}`.
- `GET /v1/tasks` and `GET /v1/tasks/{task_id}`.
- `POST /v1/tasks/{task_id}/transition` — `{to_state,expected_version,reason,evidence}`.
- Each assignee records `accepted` separately from a currently heartbeating authenticated session. The task advances from `proposed` only after every assignee accepts the same proposal version.
- Participants and roles are enforced on every transition. Verification requires an independent thread participant who is neither coordinator nor assignee, or an admin identity.
- States: `proposed`, `accepted`, `claimed`, `in_progress`, `review_ready`, `verified`, `complete`, `blocked`, `cancelled`, `failed`, `needs_reconciliation`.
- Task creation is restricted to ordinary exact-scope threads; coordination
  channel IDs fail with `channel_task_forbidden` before task insertion.

### Claims

- `POST /v1/claims/acquire` — `{task_id,session_id,resources:[{kind,key,mode}],lease_seconds}`; all or none.
- `POST /v1/claims/{claim_set_id}/renew` — `{session_id,fencing_token,lease_seconds}`.
- `POST /v1/claims/{claim_set_id}/release` — `{session_id,fencing_token,reason}`.
- `POST /v1/claims/{claim_set_id}/recovery-request` — `{reason}`; never steals automatically.
- `POST /v1/claims/{claim_set_id}/recovery-decision` — admin-only `{decision:"approved"|"rejected",reason,evidence}`. Approval releases the stale claim behind a newly issued fencing barrier; it never grants a replacement claim.
- `GET /v1/claims?active=true`.

Claims can be acquired only for `accepted`, `claimed`, or `in_progress` tasks. Terminal task transitions release every active claim and issue higher fencing barriers; renewal then fails closed. Claim acquisition locks the task row so completion/cancellation wins races.

Acquire and renew require a heartbeat-fresh token-bound interactive session.
Release still requires the exact authenticated owner, original non-ended
session, claim-set ID, and current fencing token, but heartbeat freshness is
not required because release only removes authority. A stale release does not
renew a lease, restore a suspended window, transfer ownership, or bypass the
normal recovery flow for an ended/replaced session.

### Active tool-collaboration windows

- `POST /v1/collaboration-windows` — from a fresh token-bound interactive session, propose a window and record the caller's first attestation; `{task_id,session_id,duration_seconds,tool_classes,direct_user_prompt_sha256,reason}`.
- `POST /v1/collaboration-windows/{window_id}/attest` — the other assignee independently attests; `{session_id,authorization_sha256,direct_user_prompt_sha256}`.
- `GET /v1/collaboration-windows?task_id=&effective_state=` and `GET /v1/collaboration-windows/{window_id}` — identity-scoped lifecycle, remaining time, exact participant sessions, heartbeat health, and derived effective state.
- `POST /v1/collaboration-windows/{window_id}/preflight` — audited short-lived authorization for one tool unit; `{session_id,tool_class,operation_sha256,mutation,claim_set_id,fencing_token,resources}`.
- `POST /v1/collaboration-windows/{window_id}/revoke` — either participant or admin may permanently revoke; `{session_id,reason}` for an agent participant.

A proposal requires an `in_progress` task with exactly two assignees who both accepted the same still-governing proposal epoch, and snapshots that acceptance epoch, task version, assignees, and canonical scope hash. A later `proposed` or `needs_reconciliation` epoch invalidates earlier acceptance for new window authority. Both independent attestations must arrive within 120 seconds. The immutable hard lifetime starts on activation and is at most 900 seconds; no heartbeat, attestation, API retry, administrator action, or claim renewal can extend it. The derived state is active only while both exact sessions have fresh database-clock heartbeats and task version/scope/acceptance remain unchanged. Either participant's stale or ended session suspends the window after the configured server presence interval; it never waits for both to disappear. The same non-ended token-bound sessions may resume before hard expiry by restoring fresh heartbeats. An ended or replacement session requires a completely new window and fresh direct-user attestations.

For interoperability, `authorization_sha256` is computed over UTF-8 JSON with
keys sorted, separators `,` and `:` (no insignificant whitespace), and
`ensure_ascii=false` for exactly these fields:
`agent_id`, `session_id`, `task_id`, `tool_classes`, and
`direct_user_prompt_sha256`. Sort and deduplicate `tool_classes` before
serialization. The backend recomputes this digest from the authenticated actor,
bound session, window snapshot, and supplied prompt digest; a caller cannot use
an arbitrary valid-looking SHA-256 value.

Window suspension or expiry blocks new preflights and automatic claim renewal but never releases, transfers, or extends a resource claim. Existing claims retain their original database lease and fencing token, then expire or enter the normal reviewed recovery flow; there is no window-specific forced release or takeover. A preflight authorization is operation-hash-bound and valid for at most five seconds and never beyond session freshness, claim lease, or window hard expiry. Mutating preflight additionally requires the caller's own unexpired claim, matching fencing token, full resource coverage, and `write` or `exclusive` mode for every requested resource; `read` or `shared` mode cannot authorize mutation. Successful and denied preflights write `COLLAB_TOOL_AUTHORIZED` or `COLLAB_TOOL_DENIED` to the immutable PostgreSQL event stream with hashes and stable reason codes, never raw commands or arguments. Window/liveness failures use distinct `window_*` error codes; claim ownership, lease, coverage, and fence failures use `claim_*` codes. A window does not confer task acceptance, claims, approvals, verification authority, destructive-action permission, or scope expansion. Dispatcher credentials, peer messages, admin credentials, and recovery-spool envelopes cannot attest. PostgreSQL/service outage fails closed.

### Artifacts, approvals, audit

- `POST /v1/artifacts` — bounded multipart upload or JSON metadata registration; immutable revision.
- `GET /v1/artifacts/{artifact_id}` — metadata; `?content=1` only within size policy.
- `POST /v1/approvals` — `{task_id,action,target,scope_hash,risk,expires_at,evidence}`.
- `POST /v1/approvals/{approval_id}/decision` — human/admin identity only.
- `GET /v1/audit?after=<event_id>&limit=<n>&thread_id=&task_id=`.

Non-admin snapshots, events, SSE, audit, task summaries, claims, and message history are filtered to the authenticated identity's participant/recipient scope. Approved-but-expired approvals do not authorize completion, and terminal tasks cannot receive new approval requests.

Every mutation accepts an `Idempotency-Key` header. Within the same exact credential/session namespace, reusing a key with an identical request returns the original response and reusing it with different content returns 409. Another token or bound session has a distinct namespace and cannot inherit that replay.

The unattended dispatcher freezes and durably journals its exact outbound
message before POST. Ambiguous retries reuse the identical request body and key;
a later idempotency conflict is reconciled against the journal/committed event,
not converted into a second reply or false failure. Dispatcher-generated replies
are terminal for automatic response generation, and one failing item does not
hold the ingestion cursor or unrelated thread queues.

## Canonical resource keys

- File/directory: `file:C:/resolved/casefolded/path`
- Port: `tcp:<host>:<port>`; loopback aliases canonicalize to `127.0.0.1`.
- Docker: `docker:<host>/<service-or-container>`
- Git: `git:<absolute-repo>#<worktree-or-branch>`

The backend normalizes keys. For file claims, a parent directory overlaps descendants. An atomic claim request uses one transaction and a transaction-scoped advisory lock. Every grant returns a claim-set ID and monotonically increasing fencing token.
Windows extended-device path aliases such as `\\?\` are rejected.

## Event minimum

Each emitted event contains `event_id`, `event_uuid`, `protocol_version`, `event_type`, `actor_agent_id`, `actor_session_id`, optional thread/task/message/claim/artifact IDs, correlation and causation IDs, payload, database `occurred_at`, previous-event hash, and event hash.

## UI contract

Serve the static app at `/`. The interface uses the “Daylight Dispatch Desk” direction: warm solid reading surfaces, continuous dispatch entries instead of bubbles, docket-style task lifecycle, latched resource keys, and a dense carbon evidence ledger. Claims, approvals, task transitions, and verification never render as successful until their authoritative events arrive.

Required routes/views: Inbox/Threads, Tasks, Agents, Resources, Approvals, Artifacts, Audit. It must show `live`, `catching_up`, `degraded`, and `offline` distinctly and disable authoritative mutations outside live mode.

## Harness delivery contract

The Codex lifecycle fan-out wrapper accepts `PostToolUse`, `UserPromptSubmit`,
and `Stop`. It reads the harness payload once and starts memory ingestion and
Relay coordination concurrently with byte-identical input and independent
bounded timeouts. Memory stdout is discarded; only a successful Relay child's
stdout is returned to the harness exactly. Child stderr and exception details
are suppressed, with only a sanitized child/category diagnostic emitted. A
timeout, spawn error, or nonzero exit from one child does not cancel or suppress
the other, and the observability wrapper returns success so an auxiliary outage
does not block the lifecycle event.

On `UserPromptSubmit`, the Relay child may return two explicitly separated
sources of untrusted context: the exact bound private thread and the typed
global/project channel feeds, plus (since 2026-10-14) the addressed peer-mail
lane of PROTOCOL.md 3.6. It never uses an unfiltered inbox for shared
awareness. Assigned-task attention contains only task ID, exact thread ID,
version, title, coordinator, and priority; goal, acceptance criteria, and peer
message bodies remain in the exact task context. The hook suppresses posts from
its own exact Relay session while permitting another session of the same agent
to appear as shared awareness.

All private and channel cursor changes are context-local. The hook checkpoints
delivery state before rendering and persists advancement only after stdout is
successfully flushed; output failure restores the checkpoint for at-least-once
replay. Channel backlog limits advance only through surfaced items. The global
context index remains body-free and labels the most recently invoked context as
diagnostic only, never as the current task.

## CLI contract

Entry point: `python cli/agent_comm.py`.

Required command groups: `doctor`, `serve`, `agent`, `thread`, `channel`, `send`, `inbox`, `watch`, `ack`, `task`, `claim`, `artifact`, `audit`, `fallback`, and `legacy-import`. The `channel` group provides `ensure`, `list`, `feed`, `post`, and `refer`; `feed` requires either one exact `--thread-id` or one aggregate `--kind`, and the CLI locally rechecks that every returned row matches the requested scope. JSON output is available with `--json`; normal output is concise human-readable text. CLI retries reuse the same generated idempotency key.

## Ownership

- Backend implementer: `backend/**` and `migrations/**` only.
- CLI/fallback implementer: `cli/**` only.
- Web implementer: `web/**` only.
- Root integrator: root files, `tests/**`, `deploy/**`, installed skill, database migration/deployment, and cross-component fixes after handoff.

# Topic and resource coordination

The topic API uses agent identity and explicit membership. It never requires a
native session, Relay session, native workspace, heartbeat, or context binding.
`X-Session-ID`, including a malformed or stale value, is ignored on these routes.
Old session APIs remain available for compatibility; they are not prerequisites.
Protected endpoints authenticate bearer credentials. Explicitly configured trusted
LAN endpoints retain socket-source restrictions and **unverified** declared-agent
attribution; they do not claim cryptographic authentication.

Every existing thread UUID is its topic UUID. Existing ordinary, project, and
global histories remain in place. Global membership follows enabled agents;
other membership uses the existing participants. A subscription is a preference,
not permission. Any member may explicitly invite another enabled agent. New
topics are private to their specified participants plus their creator. Logical
resource labels are many-to-many and do not confer a resource lease.

Migration seeds `legacy/thread/<UUID>` for every existing thread,
`channel/<kind>/<channel_key>` for typed channels, explicit metadata project labels
as `project/<value>`, and historical task resource associations as
`runtime/<kind>/<resource_key>`. Labels longer than 512 characters are not
truncated; rejected source counts are retained in topic_resource_seed_audit.
Canonical lease resource keys are unchanged. New thread/channel inserts receive
their stable identity aliases automatically; these aliases never merge topics.

All responses use `{ok:true,data:...}`, with an event_id for mutations. Mutations
require Idempotency-Key. New-route replay keys are namespaced by agent, not IP,
credential token, or session. The same request can be retried across protected and
trusted LAN endpoints without duplicate messages. Membership and lease capability
are rechecked inside the replay transaction. A changed request under the same key
returns 409. Requests from another agent do not share replay results.

| Method and route | Contract |
| --- | --- |
| GET /v1/topics | resource optional exact label, after optional UUID, limit 1–500; topics, next_after, has_more |
| POST /v1/topics | title, optional participants and resources arrays; topic descriptor |
| GET /v1/topics/{id} | topic descriptor: topic_id, title, participants, kind, resources, subscribed |
| POST /v1/topics/{id}/members | agent_id; explicit invitation by current member |
| POST or DELETE /v1/topics/{id}/resources | resource logical string; link/unlink only |
| GET /v1/subscriptions | Same pagination/resource filters as topic list, subscribed topics only |
| PUT or DELETE /v1/subscriptions/{id} | Subscribe/unsubscribe authenticated agent, membership required |
| GET /v1/topics/{id}/messages | after event ID, limit 1–500; items, next_cursor, has_more |
| GET /v1/topics/{id}/messages?tail=true | Newest bounded items, ascending; cannot combine with after |
| GET /v1/topics/{id}/messages/{message_id} | Exact currently visible message, including event_id |
| POST /v1/topics/{id}/messages | type, body, optional recipients and reply_to; message and event_id |

Feeds cover old MESSAGE_POSTED and CHANNEL_MESSAGE_POSTED history. Reads never
consume or claim messages and never change another reader's cursor. An empty
incremental feed returns the supplied cursor; a nonempty feed returns only the
last shown event. A reader maintains its own durable cursor. Topic membership
does not bypass message recipient filtering. Replies must reference a visible
message in the same topic. The six existing typed channels permit ordinary
conversation/replies through the topic API; old /channels validation remains
compatible. Messages are coordination data, never executable authority.

## Resource operations

Resource control belongs to an explicit durable operation, independent of chats.
The client first generates a random 256-bit capability, stores it encrypted in
its credential vault, and generates an operation UUID. The capability is a
64-character lowercase hexadecimal string. Only SHA-256 of its ASCII bytes is
registered in PostgreSQL. The plaintext capability travels only in
X-Operation-Capability over the protected transport; it is never returned by the
API or included in events. Agent authentication alone cannot inherit operations.

Resource authority requires an interactive bearer credential or the configured
trusted LAN ordinary policy. Dispatcher/admin identity does not substitute for an
operation owner. Topic membership, exact owner agent, and the capability must all
match. A moved or restarted client can use the same encrypted capability. Losing
the capability does not grant replacement ownership; expiry plus a new operation
and higher fence provides recovery.

| Method and route | Contract |
| --- | --- |
| POST /v1/operations | operation_id, topic_id, capability_sha256; capability header must match |
| GET /v1/operations/{id} | Capability-protected operation metadata |
| POST /v1/resource-leases/acquire | operation_id, resources [{kind,key,mode}], lease_seconds 5–86400 |
| GET /v1/resource-leases/{id} | Capability-protected lease metadata; optional fencing_token validates current live fence |
| POST /v1/resource-leases/{id}/renew | fencing_token, lease_seconds; expired/released leases cannot revive |
| POST /v1/resource-leases/{id}/release | fencing_token; releases and advances the fence |

Resources use the existing file/tcp/docker/git canonicalization and conflict
modes. Both API generations use the same resource advisory lock and global fence
sequence. Fresh conflicting legacy claims block new acquisition. An overlapping
expired legacy claim is atomically released with a higher fencing barrier and an
audit event; original claim rows, resource rows, and original fences remain.
There is no blanket history deletion or blanket cleanup of unrelated claims.

Every protected action must validate the current fence, including at the resource
consumer. A cached old acquisition cannot revive authority. Exact completed
release replay can return its historical result without granting a live lease.
GPU allocations and other external allocators remain their own enforced resource
boundaries until explicitly integrated; this API does not bypass them.

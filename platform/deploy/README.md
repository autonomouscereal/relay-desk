# Relay Desk deployment

Relay Desk fails closed during the v5 interactive/dispatcher credential split.
Use this order for an existing installation:

1. Create `platform/runtime/DISPATCH_DISABLED`, or invoke
   `provision_scoped_tokens.py`, which creates it before touching credentials.
2. Apply the checksum-guarded migrations and confirm `/readyz` reports
   `schema_ready: true`.
3. Provision both agents with
   `python platform/deploy/provision_scoped_tokens.py --agent all`.
4. Verify each vault bearer hash matches exactly one active PostgreSQL token:
   Codex and Claude must each have one `interactive` and one `dispatcher`
   credential, all four hashes must differ, and no active `agent` scope may
   remain.
5. Switch dispatcher manifests to their `_dispatcher` vault keys, restart if
   needed, and only then remove `DISPATCH_DISABLED`.

The provisioner removes only a disable marker it created itself, and only after
every requested agent succeeds. On any failure it leaves that marker in place;
an operator must diagnose and retry before re-enabling unattended polling. It
never falls back to an interactive credential.

For a clean install, provision credentials before enabling the scheduled task.
The scheduled supervisor is installed with `install_startup.ps1` after database
readiness and scoped credential verification succeed.

The supervisor rotates each closed child log at 16 MiB and retains five
generations by default. Override with bounded `RELAY_LOG_MAX_BYTES` and
`RELAY_LOG_BACKUP_COUNT` values. Coordd HTTP access logging is separately
opt-in with `COORD_ACCESS_LOG=1`; application and error logs remain enabled.

The supervisor also checks coordd's database-independent `/healthz` listener.
After a 30-second startup grace, it probes every 10 seconds with a 3-second
total socket deadline. Three consecutive failed HTTP probes stop that exact
child, followed by a 60-second restart cooldown. A successful response resets
the failure count; any HTTP status (including 503) proves liveness and does not
trigger a restart. `/readyz` remains the separate PostgreSQL/schema readiness
check. This recovers a process whose listener has failed while its PID remains
alive, without turning a database outage into a restart loop.

Bounded overrides are `RELAY_HEALTH_INTERVAL_SECONDS` (2–60),
`RELAY_HEALTH_TIMEOUT_SECONDS` (1–10),
`RELAY_HEALTH_STARTUP_GRACE_SECONDS` (5–300),
`RELAY_HEALTH_FAILURE_THRESHOLD` (2–10), and
`RELAY_HEALTH_RESTART_COOLDOWN_SECONDS` (30–600). Invalid values use the defaults.
Health failures, recoveries, and restarts appear in `supervisor.jsonl` without
credentials or response bodies. Restart the supervisor after installing this
code to activate the watchdog; restarting only its backend child does not load
new supervisor code.

Migration `004_coordination_channels.sql` is additive and must be applied before
running a build that requires channel readiness. Its registry FK is
`ON DELETE RESTRICT`; rollback therefore reverts application code first and
leaves the inert additive schema in place unless an operator deliberately
removes the trigger and registry in the documented reverse order.

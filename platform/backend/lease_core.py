"""One conflict lock and canonical resource namespace for old and new leases."""
from .errors import ApiError
from .validation import resources_overlap, modes_conflict


async def lock_resources(connection):
    await connection.execute("SELECT pg_advisory_xact_lock(hashtext('agent_coordination:resource_claims'))")


def conflicts(resources, rows):
    return any(resources_overlap(item, {'kind':row['kind'],'key':row['resource_key'],
               'match_key':row['match_key'],'mode':row['mode']})
               and modes_conflict(item['mode'],row['mode']) for item in resources for row in rows)


async def assert_legacy_compatible(connection, resources):
    """Caller MUST hold lock_resources before granting/reviving a legacy claim."""
    rows=await connection.fetch('''SELECT i.kind,i.resource_key,i.match_key,i.mode
        FROM agent_coordination.resource_lease_items i
        JOIN agent_coordination.resource_leases l USING(lease_id)
        WHERE l.status='active' AND l.lease_expires_at>clock_timestamp()''')
    if conflicts(resources, rows):
        raise ApiError(409,'resource_conflict','Resource is held by an operation lease')


async def assert_available(connection, resources):
    await assert_legacy_compatible(connection,resources)
    rows=await connection.fetch('''SELECT i.kind,i.resource_key,i.match_key,i.mode
        FROM agent_coordination.resource_claims i
        JOIN agent_coordination.claim_sets c USING(claim_set_id)
        WHERE c.status IN ('active','recovery_requested')''')
    if conflicts(resources,rows):
        raise ApiError(409,'resource_conflict','Resource is held by a legacy claim')

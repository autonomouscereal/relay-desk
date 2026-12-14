"""Agent-authenticated operation capabilities and fenced leases, no sessions.

The client generates/stores its capability before registering its public hash.
Only the capability hash is persisted. No endpoint returns either capability or
hash; topic membership plus the capability must be revalidated on replay.
"""
import hashlib
import hmac
import re
import uuid
from .auth import auth_context, require_topic_operator
from .api_topics import topic_for_actor, precheck
from .api_coordination import _parse_resources
from .db import EventSpec, emit_event, jsonable
from .errors import ApiError, success
from .mutation import execute_mutation, mutation_success
from .validation import json_body, require_only, uuid_field, path_uuid, int_field, string_field, query_int
from .lease_core import lock_resources, assert_available

HEX=re.compile(r'^[0-9a-f]{64}$')


def public_operation(row):
    return jsonable({key:row[key] for key in ('operation_id','topic_id','owner_agent_id','created_at')})


def capability_digest(request):
    values=request.headers.getall('X-Operation-Capability',[])
    if len(values)!=1 or not HEX.fullmatch(values[0]):
        raise ApiError(403,'operation_capability_required','One valid operation capability is required')
    return hashlib.sha256(values[0].encode('ascii')).hexdigest()


async def operation_for_actor(connection, operation_id, actor, digest, *, lock=False):
    row=await connection.fetchrow('SELECT * FROM agent_coordination.resource_operations WHERE operation_id=$1',operation_id)
    if not row or row['owner_agent_id']!=actor.agent_id or not hmac.compare_digest(row['capability_sha256'],digest):
        raise ApiError(403,'operation_forbidden','Operation capability and owner must match')
    # Shared order: resource lock (if needed), topic, operation, lease, event.
    # Register also locks topic before operation insertion. Never hold event_chain
    # while first waiting for the topic FK lock during lazy legacy retirement.
    await topic_for_actor(connection,row['topic_id'],actor,lock=lock)
    if lock:
        row=await connection.fetchrow('SELECT * FROM agent_coordination.resource_operations WHERE operation_id=$1 FOR UPDATE',operation_id)
    return row


async def create_operation(request):
    actor=require_topic_operator(request)
    body=await json_body(request,request.app['config'].max_json_bytes)
    require_only(body,{'operation_id','topic_id','capability_sha256'})
    operation_id=uuid_field(body,'operation_id')
    topic_id=uuid_field(body,'topic_id')
    digest=string_field(body,'capability_sha256',maximum=64)
    if not HEX.fullmatch(digest) or not hmac.compare_digest(digest,capability_digest(request)):
        raise ApiError(422,'invalid_capability_hash','Hash must match the supplied capability')
    await precheck(request,topic_id)
    async def operation(connection,key):
        await topic_for_actor(connection,topic_id,actor,lock=True)
        # Retrying the same operation with another key remains safe and explicit.
        row=await connection.fetchrow('''INSERT INTO agent_coordination.resource_operations
            (operation_id,topic_id,owner_agent_id,capability_sha256) VALUES($1,$2,$3,$4)
            ON CONFLICT DO NOTHING RETURNING *''',operation_id,topic_id,actor.agent_id,digest)
        if not row:
            row=await operation_for_actor(connection,operation_id,actor,digest)
            if row['topic_id']!=topic_id:
                raise ApiError(409,'operation_conflict','Operation already belongs to another topic')
        event=await emit_event(connection,EventSpec(event_type='RESOURCE_OPERATION_REGISTERED',actor_agent_id=actor.agent_id,actor_session_id=None,
            idempotency_key=key,thread_id=topic_id,payload={'operation_id':str(operation_id)}))
        return mutation_success({'operation':public_operation(row)},event['event_id'],201)
    async def replay_guard(connection,stored):
        await operation_for_actor(connection,operation_id,actor,digest,lock=True)
    return await execute_mutation(request,body,operation,replay_guard=replay_guard)


async def get_operation(request):
    actor=require_topic_operator(request)
    operation_id=path_uuid(request,'operation_id')
    digest=capability_digest(request)
    async with request.app['database'].require_pool().acquire() as connection:
        row=await operation_for_actor(connection,operation_id,actor,digest)
    return success({'operation':public_operation(row)})


async def acquire(request):
    actor=require_topic_operator(request)
    body=await json_body(request,request.app['config'].max_json_bytes)
    require_only(body,{'operation_id','resources','lease_seconds'})
    operation_id=uuid_field(body,'operation_id')
    resources=_parse_resources(body)
    seconds=int_field(body,'lease_seconds',minimum=5,maximum=86400)
    digest=capability_digest(request)
    async with request.app['database'].require_pool().acquire() as connection:
        await operation_for_actor(connection,operation_id,actor,digest)
    async def operation(connection,key):
        await lock_resources(connection)
        owned=await operation_for_actor(connection,operation_id,actor,digest,lock=True)
        # Existing claims and new leases share the same lock and fence sequence.
        # Retirement is audited and only touches expired overlapping legacy holds.
        from .legacy_resource_compat import retire_expired_legacy
        await retire_expired_legacy(connection,resources,actor.agent_id,key)
        await assert_available(connection,resources)
        lease_id=uuid.uuid4()
        row=await connection.fetchrow('''INSERT INTO agent_coordination.resource_leases
            (lease_id,operation_id,owner_agent_id,topic_id,lease_expires_at)
            VALUES($1,$2,$3,$4,clock_timestamp()+($5::integer*interval '1 second')) RETURNING *''',
            lease_id,operation_id,actor.agent_id,owned['topic_id'],seconds)
        for item in resources:
            await connection.execute('''INSERT INTO agent_coordination.resource_lease_items
                (lease_id,kind,resource_key,match_key,mode) VALUES($1,$2,$3,$4,$5)''',
                lease_id,item['kind'],item['key'],item['match_key'],item['mode'])
        event=await emit_event(connection,EventSpec(event_type='RESOURCE_LEASE_ACQUIRED',actor_agent_id=actor.agent_id,actor_session_id=None,
            idempotency_key=key,thread_id=owned['topic_id'],payload={'lease':jsonable(row),'resources':resources}))
        return mutation_success({'lease':jsonable(row),'resources':resources},event['event_id'],201)
    async def replay_guard(connection,stored):
        await lock_resources(connection)
        await operation_for_actor(connection,operation_id,actor,digest,lock=True)
        previous=stored['data']['lease']
        row=await lease_for_actor(connection,uuid.UUID(previous['lease_id']),actor,digest,lock=True)
        if not row['live'] or row['fencing_token']!=previous['fencing_token']:
            raise ApiError(409,'stale_fence','Historical acquisition is no longer live')
    return await execute_mutation(request,body,operation,replay_guard=replay_guard)


async def lease_for_actor(connection, lease_id, actor, digest, *, lock=False):
    sql="""SELECT *,status='active' AND lease_expires_at>clock_timestamp() AS live
        FROM agent_coordination.resource_leases WHERE lease_id=$1"""
    row=await connection.fetchrow(sql,lease_id)
    if not row:
        raise ApiError(404,'lease_not_found','Lease does not exist')
    await operation_for_actor(connection,row['operation_id'],actor,digest,lock=lock)
    if lock:
        row=await connection.fetchrow(sql+' FOR UPDATE',lease_id)
    return row


async def get_lease(request):
    actor=require_topic_operator(request)
    lease_id=path_uuid(request,'lease_id')
    digest=capability_digest(request)
    fence=query_int(request,'fencing_token',0,0,9223372036854775807)
    async with request.app['database'].require_pool().acquire() as connection:
        row=await lease_for_actor(connection,lease_id,actor,digest)
        if fence and (not row['live'] or row['fencing_token']!=fence):
            raise ApiError(409,'stale_fence','Lease fence is no longer live')
        items=await connection.fetch('SELECT kind,resource_key AS key,mode FROM agent_coordination.resource_lease_items WHERE lease_id=$1 ORDER BY resource_key',lease_id)
    return success({'lease':jsonable(row),'resources':jsonable(items)})


async def mutate_lease(request):
    actor=require_topic_operator(request)
    lease_id=path_uuid(request,'lease_id')
    digest=capability_digest(request)
    renew=request.path.endswith('/renew')
    body=await json_body(request,request.app['config'].max_json_bytes)
    require_only(body,{'fencing_token','lease_seconds'} if renew else {'fencing_token'})
    fence=int_field(body,'fencing_token',minimum=1,maximum=9223372036854775807)
    seconds=int_field(body,'lease_seconds',minimum=5,maximum=86400) if renew else 0
    async with request.app['database'].require_pool().acquire() as connection:
        await lease_for_actor(connection,lease_id,actor,digest)
    async def operation(connection,key):
        await lock_resources(connection)
        row=await lease_for_actor(connection,lease_id,actor,digest,lock=True)
        if not row['live'] or row['fencing_token']!=fence:
            raise ApiError(409,'stale_fence','Lease fence is no longer live')
        if renew:
            updated=await connection.fetchrow('''UPDATE agent_coordination.resource_leases
                SET lease_expires_at=clock_timestamp()+($2::integer*interval '1 second')
                WHERE lease_id=$1 RETURNING *''',lease_id,seconds)
        else:
            updated=await connection.fetchrow('''UPDATE agent_coordination.resource_leases
                SET status='released',released_at=clock_timestamp(),
                    fencing_token=nextval('agent_coordination.fencing_token_seq')
                WHERE lease_id=$1 RETURNING *''',lease_id)
        event=await emit_event(connection,EventSpec(event_type='RESOURCE_LEASE_RENEWED' if renew else 'RESOURCE_LEASE_RELEASED',
            actor_agent_id=actor.agent_id,actor_session_id=None,idempotency_key=key,thread_id=row['topic_id'],payload={'lease':jsonable(updated),'previous_fencing_token':fence}))
        return mutation_success({'lease':jsonable(updated)},event['event_id'])
    async def replay_guard(connection,stored):
        await lock_resources(connection)
        row=await lease_for_actor(connection,lease_id,actor,digest,lock=True)
        previous=stored['data']['lease']
        if renew:
            valid=row['live'] and row['fencing_token']==fence
        else:
            # Returning an already-completed release grants no authority. This
            # permits response-loss recovery while the request digest binds the
            # exact previous fence and the capability binds the operation.
            valid=row['status']=='released' and row['fencing_token']==previous['fencing_token']
        if not valid:
            raise ApiError(409,'stale_fence','Lease has changed since this result')
    return await execute_mutation(request,body,operation,replay_guard=replay_guard)

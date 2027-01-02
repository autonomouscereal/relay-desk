"""Session-independent access to existing thread histories and topic preferences.

Subscriptions never grant membership. Cursors belong to readers, not the server;
reads do not advance another reader or assign an attended session.
"""
from __future__ import annotations

import uuid
from aiohttp import web
from .auth import auth_context
from .db import EventSpec, emit_event, jsonable
from .errors import ApiError, success
from .mutation import execute_mutation, mutation_success
from .validation import (json_body, path_uuid, query_int, require_only,
                         string_field, string_list_field, uuid_field, uuid_value,
                         validate_agent_id)
from .api_coordination import MESSAGE_TYPES


async def topic_for_actor(connection, topic_id, actor, *, lock=False):
    row = await connection.fetchrow('''
        SELECT t.*, COALESCE(c.kind,'ordinary') AS kind, c.channel_key,
          EXISTS(SELECT 1 FROM agent_coordination.agents a
                 WHERE a.agent_id=$2 AND a.enabled) AS actor_enabled
        FROM agent_coordination.threads t
        LEFT JOIN agent_coordination.coordination_channels c USING(thread_id)
        WHERE t.thread_id=$1''' + (' FOR UPDATE OF t' if lock else ''),
        topic_id, actor.agent_id)
    if not row:
        raise ApiError(404, 'topic_not_found', 'Topic does not exist')
    if not (actor.is_admin or actor.agent_id in row['participants']
            or (row['kind'] == 'global' and row['actor_enabled'])):
        raise ApiError(403, 'topic_forbidden', 'Identity is not a topic member')
    if row['kind']=='global':
        row=dict(row)
        row['participants']=[r['agent_id'] for r in await connection.fetch(
            'SELECT agent_id FROM agent_coordination.agents WHERE enabled ORDER BY agent_id')]
    return row


async def precheck(request, topic_id):
    async with request.app['database'].require_pool().acquire() as connection:
        return await topic_for_actor(connection, topic_id, auth_context(request))


def replay_membership(request, topic_id=None):
    async def guard(connection, stored):
        target=topic_id or uuid.UUID(stored['data']['topic']['topic_id'])
        await topic_for_actor(connection,target,auth_context(request),lock=True)
    return guard


def descriptor(row):
    return {**{key: jsonable(row[key]) for key in ('title','participants','kind')},
            'topic_id': str(row['thread_id']),
            'channel_key':row.get('channel_key'),
            'resources': list(row.get('resources', [])),
            'subscribed': bool(row.get('subscribed', False))}


def resource_key(body):
    value = string_field(body, 'resource', maximum=512)
    if any(ord(c) < 32 for c in value):
        raise ApiError(422, 'invalid_resource', 'Resource labels cannot contain controls')
    return value


def optional_list(body,name,*,maximum=100,item_maximum=128):
    if name not in body or body[name]==[]:
        return []
    return string_list_field(body,name,maximum_items=maximum,item_maximum=item_maximum)


async def list_topics(request):
    actor = auth_context(request)
    limit = query_int(request, 'limit', 100, 1, 500)
    after = uuid_value(request.query['after'], 'after') if request.query.get('after') else None
    resource = request.query.get('resource')
    if resource is not None:
        resource = resource_key({'resource': resource})
    subscribed_only = request.path == '/v1/subscriptions'
    async with request.app['database'].require_pool().acquire() as connection:
        rows = await connection.fetch('''
            SELECT t.thread_id,t.title,
              CASE WHEN c.kind='global' THEN ARRAY(SELECT agent_id FROM agent_coordination.agents WHERE enabled ORDER BY agent_id)
                   ELSE t.participants END AS participants,
              COALESCE(c.kind,'ordinary') AS kind,c.channel_key,
              ARRAY(SELECT r.resource_key FROM agent_coordination.topic_resources r
                    WHERE r.topic_id=t.thread_id ORDER BY r.resource_key) AS resources,
              EXISTS(SELECT 1 FROM agent_coordination.topic_subscriptions s
                     WHERE s.topic_id=t.thread_id AND s.agent_id=$1) AS subscribed
            FROM agent_coordination.threads t
            LEFT JOIN agent_coordination.coordination_channels c USING(thread_id)
            WHERE ($2 OR $1=ANY(t.participants) OR (c.kind='global' AND EXISTS(
                SELECT 1 FROM agent_coordination.agents WHERE agent_id=$1 AND enabled)))
              AND ($3::uuid IS NULL OR t.thread_id>$3)
              AND ($4::text IS NULL OR EXISTS(SELECT 1 FROM agent_coordination.topic_resources r
                   WHERE r.topic_id=t.thread_id AND r.resource_key=$4))
              AND (NOT $5 OR EXISTS(SELECT 1 FROM agent_coordination.topic_subscriptions s
                   WHERE s.topic_id=t.thread_id AND s.agent_id=$1))
            ORDER BY t.thread_id LIMIT $6''', actor.agent_id, actor.is_admin,
            after, resource, subscribed_only, limit+1)
    more = len(rows)>limit
    rows = rows[:limit]
    return success({'topics': [descriptor(row) for row in rows],
                    'has_more': more,
                    'next_after': str(rows[-1]['thread_id']) if rows else None})


async def create_topic(request):
    actor = auth_context(request)
    body = await json_body(request, request.app['config'].max_json_bytes)
    require_only(body, {'title','participants','resources'})
    title = string_field(body, 'title', maximum=500)
    participants = sorted(set(optional_list(body,'participants')+[actor.agent_id]))
    resources = sorted(set(optional_list(body,'resources',item_maximum=512)))
    for item in participants:
        validate_agent_id(item)
    for item in resources:
        resource_key({'resource':item})
    async def operation(connection,key):
        enabled = await connection.fetchval('''SELECT count(*) FROM agent_coordination.agents
            WHERE agent_id=ANY($1::text[]) AND enabled''', participants)
        if enabled != len(participants):
            raise ApiError(422,'invalid_members','Every member must be an enabled agent')
        topic_id = uuid.uuid4()
        row = await connection.fetchrow('''INSERT INTO agent_coordination.threads
            (thread_id,title,created_by,participants,metadata) VALUES($1,$2,$3,$4,$5) RETURNING *''',
            topic_id,title,actor.agent_id,participants,{'topic':True})
        resources_with_alias=sorted(set(resources)|{'legacy/thread/'+str(topic_id)})
        for resource in resources:
            await connection.execute('INSERT INTO agent_coordination.topic_resources VALUES($1,$2) ON CONFLICT DO NOTHING',topic_id,resource)
        event = await emit_event(connection,EventSpec(event_type='TOPIC_CREATED',actor_agent_id=actor.agent_id,actor_session_id=None,
            idempotency_key=key,thread_id=topic_id,recipients=participants,payload={'resources':resources}))
        return mutation_success({'topic':descriptor({**dict(row),'kind':'ordinary','resources':resources_with_alias})},event['event_id'],201)
    return await execute_mutation(request,body,operation,replay_guard=replay_membership(request))


async def get_topic(request):
    actor=auth_context(request)
    topic_id=path_uuid(request,'topic_id')
    async with request.app['database'].require_pool().acquire() as connection:
        row=dict(await topic_for_actor(connection,topic_id,actor))
        row['resources']=[r['resource_key'] for r in await connection.fetch(
            'SELECT resource_key FROM agent_coordination.topic_resources WHERE topic_id=$1 ORDER BY resource_key',topic_id)]
        row['subscribed']=await connection.fetchval('SELECT EXISTS(SELECT 1 FROM agent_coordination.topic_subscriptions WHERE topic_id=$1 AND agent_id=$2)',topic_id,actor.agent_id)
    return success({'topic':descriptor(row)})


async def subscription(request):
    actor = auth_context(request)
    topic_id = path_uuid(request,'topic_id')
    await precheck(request,topic_id)  # Also enforced on an idempotent replay.
    async def operation(connection,key):
        await topic_for_actor(connection,topic_id,actor,lock=True)
        enabled = request.method == 'PUT'
        if enabled:
            await connection.execute('''INSERT INTO agent_coordination.topic_subscriptions(agent_id,topic_id)
                VALUES($1,$2) ON CONFLICT DO NOTHING''',actor.agent_id,topic_id)
        else:
            await connection.execute('DELETE FROM agent_coordination.topic_subscriptions WHERE agent_id=$1 AND topic_id=$2',actor.agent_id,topic_id)
        event = await emit_event(connection,EventSpec(event_type='TOPIC_SUBSCRIPTION_CHANGED',actor_agent_id=actor.agent_id,actor_session_id=None,
            idempotency_key=key,thread_id=topic_id,payload={'subscribed':enabled}))
        return mutation_success({'topic_id':str(topic_id),'subscribed':enabled},event['event_id'])
    return await execute_mutation(request,{'topic_id':str(topic_id)},operation,replay_guard=replay_membership(request,topic_id))


async def change_member(request):
    actor = auth_context(request)
    topic_id = path_uuid(request,'topic_id')
    body = await json_body(request,request.app['config'].max_json_bytes)
    require_only(body,{'agent_id'})
    member = string_field(body,'agent_id',maximum=64)
    validate_agent_id(member)
    await precheck(request,topic_id)
    async def operation(connection,key):
        topic = await topic_for_actor(connection,topic_id,actor,lock=True)
        if topic['kind']=='global':
            raise ApiError(409,'global_membership','Global membership follows enabled agents')
        if not await connection.fetchval('SELECT enabled FROM agent_coordination.agents WHERE agent_id=$1',member):
            raise ApiError(422,'invalid_member','Member must be an enabled agent')
        # Explicit member invitation; subscriptions alone never enter this path.
        participants = sorted(set(topic['participants'])|{member})
        await connection.execute('UPDATE agent_coordination.threads SET participants=$2 WHERE thread_id=$1',topic_id,participants)
        event = await emit_event(connection,EventSpec(event_type='TOPIC_MEMBER_ADDED',actor_agent_id=actor.agent_id,actor_session_id=None,
            idempotency_key=key,thread_id=topic_id,payload={'agent_id':member}))
        return mutation_success({'topic_id':str(topic_id),'participants':participants},event['event_id'])
    return await execute_mutation(request,body,operation,replay_guard=replay_membership(request,topic_id))


async def link_resource(request):
    actor=auth_context(request)
    topic_id=path_uuid(request,'topic_id')
    body=await json_body(request,request.app['config'].max_json_bytes)
    require_only(body,{'resource'})
    resource=resource_key(body)
    await precheck(request,topic_id)
    async def operation(connection,key):
        await topic_for_actor(connection,topic_id,actor,lock=True)
        if request.method=='DELETE':
            await connection.execute('DELETE FROM agent_coordination.topic_resources WHERE topic_id=$1 AND resource_key=$2',topic_id,resource)
        else:
            await connection.execute('INSERT INTO agent_coordination.topic_resources VALUES($1,$2) ON CONFLICT DO NOTHING',topic_id,resource)
        event=await emit_event(connection,EventSpec(event_type='TOPIC_RESOURCE_CHANGED',actor_agent_id=actor.agent_id,actor_session_id=None,
            idempotency_key=key,thread_id=topic_id,payload={'resource':resource,'linked':request.method!='DELETE'}))
        return mutation_success({'topic_id':str(topic_id),'resource':resource,'linked':request.method!='DELETE'},event['event_id'])
    return await execute_mutation(request,body,operation,replay_guard=replay_membership(request,topic_id))


async def messages(request):
    actor=auth_context(request)
    topic_id=path_uuid(request,'topic_id')
    after=query_int(request,'after',0,0,9223372036854775807)
    limit=query_int(request,'limit',100,1,500)
    tail=request.query.get('tail','false')
    if tail not in {'true','false'} or (tail=='true' and 'after' in request.query):
        raise ApiError(422,'invalid_cursor','tail=true and after are mutually exclusive')
    async with request.app['database'].require_pool().acquire() as connection:
        await topic_for_actor(connection,topic_id,actor)
        rows=await connection.fetch('''SELECT e.event_id,m.* FROM agent_coordination.events e
            JOIN agent_coordination.messages m
              ON m.message_id=e.message_id AND m.thread_id=e.thread_id
            WHERE e.thread_id=$1 AND e.event_id>$2
              AND e.message_id IS NOT NULL
              AND e.event_type IN ('MESSAGE_POSTED','CHANNEL_MESSAGE_POSTED')
              AND NOT EXISTS (
                  SELECT 1 FROM agent_coordination.events prev
                  WHERE prev.message_id=e.message_id
                    AND prev.event_type IN ('MESSAGE_POSTED','CHANNEL_MESSAGE_POSTED')
                    AND prev.event_id<e.event_id
              )
              AND ($4 OR m.sender_agent_id=$5 OR $5=ANY(m.recipients))
            ORDER BY ''' + ('e.event_id DESC' if tail=='true' else 'e.event_id') + ' LIMIT $3',
            topic_id,after,limit+1,actor.is_admin,actor.agent_id)
    more=len(rows)>limit
    rows=rows[:limit]
    if tail=='true':
        rows=list(reversed(rows))
    return success({'topic_id':str(topic_id),'items':[jsonable(row) for row in rows],
        'next_cursor':rows[-1]['event_id'] if rows else after,'has_more':more})


async def post_message(request):
    actor=auth_context(request)
    topic_id=path_uuid(request,'topic_id')
    body=await json_body(request,request.app['config'].max_json_bytes)
    require_only(body,{'type','body','recipients','reply_to'})
    message_type=string_field(body,'type',maximum=80).upper()
    if message_type not in MESSAGE_TYPES|{'ANNOUNCEMENT','REFERRAL'}:
        raise ApiError(422,'invalid_message_type','Unsupported message type')
    text=string_field(body,'body',minimum=0,maximum=100000,strip=False)
    recipients=optional_list(body,'recipients')
    reply_to=uuid_field(body,'reply_to',required=False)
    await precheck(request,topic_id)
    async def operation(connection,key):
        topic=await topic_for_actor(connection,topic_id,actor,lock=True)
        members=topic['participants']
        if topic['kind']=='global':
            members=[r['agent_id'] for r in await connection.fetch('SELECT agent_id FROM agent_coordination.agents WHERE enabled ORDER BY agent_id')]
        targets=sorted(set(recipients or [member for member in members if member!=actor.agent_id]))
        if not set(targets)<=set(members):
            raise ApiError(422,'invalid_recipients','Recipients must be topic members')
        if reply_to:
            reply=await connection.fetchrow('SELECT thread_id,recipients,sender_agent_id FROM agent_coordination.messages WHERE message_id=$1',reply_to)
            if not reply or reply['thread_id']!=topic_id or not (actor.is_admin or actor.agent_id==reply['sender_agent_id'] or actor.agent_id in reply['recipients']):
                raise ApiError(422,'invalid_reply','Reply target must be a visible message in this topic')
        payload={'execution_authority':False,'topic_message':True}
        message_id=uuid.uuid4()
        row=await connection.fetchrow('''INSERT INTO agent_coordination.messages
            (message_id,thread_id,sender_agent_id,recipients,type,body,reply_to,payload)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *''',message_id,topic_id,actor.agent_id,targets,message_type,text,reply_to,payload)
        event=await emit_event(connection,EventSpec(event_type='MESSAGE_POSTED',
            actor_agent_id=actor.agent_id,actor_session_id=None,idempotency_key=key,thread_id=topic_id,message_id=message_id,
            recipients=targets,payload={'message':jsonable(row)}))
        return mutation_success({'message':jsonable(row)},event['event_id'],201)
    return await execute_mutation(request,body,operation,replay_guard=replay_membership(request,topic_id))


async def get_message(request):
    actor=auth_context(request)
    topic_id=path_uuid(request,'topic_id')
    message_id=path_uuid(request,'message_id')
    async with request.app['database'].require_pool().acquire() as connection:
        await topic_for_actor(connection,topic_id,actor)
        row=await connection.fetchrow('''SELECT m.*,e.event_id FROM agent_coordination.messages m
            JOIN LATERAL(SELECT event_id FROM agent_coordination.events
                WHERE message_id=m.message_id AND event_type IN ('MESSAGE_POSTED','CHANNEL_MESSAGE_POSTED')
                ORDER BY event_id LIMIT 1) e ON true
            WHERE m.message_id=$1 AND m.thread_id=$2
              AND ($3 OR m.sender_agent_id=$4 OR $4=ANY(m.recipients))''',message_id,topic_id,actor.is_admin,actor.agent_id)
        if not row:
            raise ApiError(404,'message_not_found','Visible message does not exist in this topic')
    return success({'message':jsonable(row)})

"""Additive bounded thread reads for restricted callable clients."""
from aiohttp import web
from .auth import auth_context
from .db import jsonable
from .errors import ApiError, success
from .validation import path_uuid, query_int
from .api_channels import reject_channel_use


async def thread_messages(request: web.Request) -> web.Response:
    actor = auth_context(request)
    thread_id = path_uuid(request, 'thread_id')
    after = query_int(request, 'after', 0, 0, 9223372036854775807)
    limit = query_int(request, 'limit', 20, 1, 50)
    async with request.app['database'].require_pool().acquire() as connection:
        thread = await connection.fetchrow(
            'SELECT thread_id, participants FROM agent_coordination.threads WHERE thread_id=$1', thread_id)
        if not thread:
            raise ApiError(404, 'thread_not_found', 'Thread does not exist')
        if not actor.is_admin and actor.agent_id not in thread['participants']:
            raise ApiError(403, 'thread_forbidden', 'Identity is not a participant')
        await reject_channel_use(connection, thread_id, purpose='read')
        active = await connection.fetch(
            'SELECT agent_id FROM agent_coordination.agents WHERE enabled=true AND agent_id=ANY($1::text[])',
            thread['participants'])
        rows = await connection.fetch('''
            SELECT message.message_id, message.thread_id, message.sender_agent_id,
                   message.recipients, message.type, message.body, message.reply_to,
                   message.created_at, event.event_id
            FROM agent_coordination.messages message
            JOIN LATERAL (
                SELECT event_id FROM agent_coordination.events
                WHERE message_id=message.message_id AND event_type='MESSAGE_POSTED'
                ORDER BY event_id LIMIT 1
            ) event ON true
            WHERE message.thread_id=$1 AND event.event_id>$2
              AND ($4 OR message.sender_agent_id=$5 OR $5=ANY(message.recipients))
            ORDER BY event.event_id LIMIT $3
        ''', thread_id, after, limit, actor.is_admin, actor.agent_id)
    return success({'thread_id':str(thread_id), 'participants':thread['participants'],
                    'active_participants':[row['agent_id'] for row in active],
                    'messages':[jsonable(row) for row in rows],
                    'next_after':rows[-1]['event_id'] if rows else after})

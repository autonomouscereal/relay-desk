"""Explicit unverified LAN attribution. Never infer identity from proxy headers."""
from contextvars import ContextVar
import ipaddress
import json
import logging
import uuid
from aiohttp import web
from .errors import ApiError
from .validation import json_body, validate_agent_id

attribution = ContextVar('relay_lan_attribution', default=None)
LOG = logging.getLogger('lan-attribution')

# A post-only source (COORD_LAN_POST_ONLY_SOURCES) may send one kind of request: a STATUS message posted to a topic in
# COORD_LAN_POST_ONLY_TOPICS, as an agent in COORD_LAN_POST_ONLY_AGENTS, with no recipients and no reply. Every other
# route and method, /healthz included, answers 403 source_forbidden as for any source outside the allowlist.
POST_ONLY_ROUTE = '/v1/topics/{topic_id}/messages'
POST_ONLY_FIELDS = frozenset({'type', 'body'})

def trusted_ordinary():
    value=attribution.get()
    return bool(value and value.get('ordinary_authority')=='trusted-lan')

def peer_ip(request):
    peer = request.transport.get_extra_info('peername') if request.transport else None
    return str(ipaddress.ip_address(peer[0])) if peer else ''

def post_only_route(request, config):
    """The method, route and topic of a post-only source's request, read before identity and body."""
    resource = request.match_info.route.resource
    if request.method != 'POST' or resource is None or resource.canonical != POST_ONLY_ROUTE:
        raise ApiError(403,'source_forbidden','This source may only post to its release topic')
    try:
        topic = str(uuid.UUID(request.match_info.get('topic_id', '')))
    except ValueError:
        topic = ''
    if topic not in config.lan_post_only_topics:
        raise ApiError(403,'source_forbidden','This source may only post to its release topic')

async def post_only_body(request, config, declared):
    """The agent and body of a post-only source's request. request.read() keeps the bytes for the handler."""
    if declared not in config.lan_post_only_agents:
        raise ApiError(403,'source_forbidden','This source may only post as its listed agent')
    try:
        body = await json_body(request, config.max_json_bytes)
    except ApiError as error:
        if error.code != 'malformed_json':  # 413 request_too_large keeps its answer
            raise
        body = None
    # Not JSON, or JSON that is not an object (an array, a string, a number, null): the same 403 as any other request.
    if not isinstance(body, dict):
        raise ApiError(403,'source_forbidden','This source may only post a JSON object')
    if set(body) - POST_ONLY_FIELDS or str(body.get('type', '')).strip().upper() != 'STATUS':
        raise ApiError(403,'source_forbidden','This source may only post STATUS messages with a body')

@web.middleware
async def lan_boundary(request, handler):
    config = request.app['config']
    if not config.lan_declared_identity:
        return await handler(request)
    source = peer_ip(request)
    declared = request.headers.get('X-Agent-ID', '').strip().lower()
    post_only = source not in config.lan_allowed_sources and source in config.lan_post_only_sources
    status = 500
    # 'post_only' is added only for a post-only source, so every other request's attribution (and the events that carry
    # it) stays as it was.
    marker = attribution.set({'mode':'lan-declared','verified':False,'source_ip':source,'declared_agent_id':declared[:64],
        'ordinary_authority':'trusted-lan' if config.lan_trusted_ordinary and not post_only else 'none',
        'allowed_sources':list(config.lan_allowed_sources),**({'post_only':True} if post_only else {})})
    try:
        if source not in config.lan_allowed_sources and not post_only:
            raise ApiError(403,'source_forbidden','Socket source is not allowed')
        if post_only:
            post_only_route(request, config)
        if request.path not in {'/healthz'}:
            if len(request.headers.getall('X-Agent-ID',[])) != 1:
                raise ApiError(400,'declared_agent_required','Send one unverified X-Agent-ID')
            validate_agent_id(declared)
            if declared in {'admin','human-admin','dispatcher'}:
                raise ApiError(403,'reserved_identity','LAN declarations cannot claim privileged identities')
        if post_only:
            await post_only_body(request, config, declared)
        response = await handler(request)
        status = response.status
        if not response.prepared:
            response.headers['X-Identity-Verified']='false'
            response.headers['X-Attribution-Mode']='lan-declared'
        return response
    except ApiError as error:
        status = error.status
        return error.response()
    finally:
        LOG.warning(json.dumps({'event':'lan_request','source_ip':source,'declared_agent_id':declared[:64],
                               'identity_verified':False,'method':request.method,'route':str(request.match_info.route.resource),
                               'status':status,**({'post_only':True} if post_only else {})},sort_keys=True))
        attribution.reset(marker)

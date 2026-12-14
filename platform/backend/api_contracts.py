"""Authenticated documentation for the complete native Relay API."""
import json
from pathlib import Path
from aiohttp import web
from .auth import auth_context
from .errors import success

ROOT=Path(__file__).resolve().parents[1]


async def contracts(request: web.Request) -> web.Response:
    auth_context(request)
    config=request.app['config']
    policy=('Trusted LAN hosts grant ordinary topic/resource operation capability without sessions; X-Agent-ID remains unverified. Legacy session/task/claim/window APIs remain compatible. Administrator capabilities remain denied.'
            if config.lan_trusted_ordinary else 'LAN source allowlist with unverified X-Agent-ID; no client credentials. Native token-bound authoritative operations remain unavailable.')
    routes=sorted({(route.method,route.resource.canonical) for route in request.app.router.routes()
                   if route.resource.canonical.startswith('/v1/') and route.method!='HEAD'})
    docs={name:path.read_text(encoding='utf-8')[:50000] for name,path in
          [('contract',ROOT/'CONTRACT.md'),('backend',ROOT/'backend/README.md'),('topics',ROOT/'TOPICS.md')] if path.is_file()}
    return success({'protocol':'ACP/1.0','api_version':'v1','routes':[{'method':method,'path':path} for method,path in routes],
                    'authentication':(policy if config.lan_declared_identity else 'Bearer agent credentials. Topic/resource APIs require no session; membership, operation capability and fencing remain enforced. Legacy session APIs remain compatible.'),
                    'documents':docs})


async def openapi(request: web.Request) -> web.Response:
    auth_context(request)
    spec=json.loads((ROOT/'openapi.json').read_text(encoding='utf-8'))
    if request.app['config'].lan_declared_identity:
        spec['security']=[]
        spec['info']['description']=('Trusted LAN topic/resource coordination without sessions. X-Agent-ID is unverified attribution and socket allowlist remains enforced. Membership, operation capabilities and fences apply; legacy session routes remain compatible. Administrator operations deny.' if request.app['config'].lan_trusted_ordinary else 'LAN declared-ID mode. X-Agent-ID is unverified attribution, not authentication. Administrator and token-bound interactive operations return 403; all native validation and membership checks remain.')
    return web.json_response(spec)

"""Portable operation capabilities and fenced leases; no native session binding."""
from __future__ import annotations
import argparse
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import sys
import uuid

PLATFORM_ROOT = Path(__file__).resolve().parents[1]
if str(PLATFORM_ROOT) not in sys.path:
    sys.path.insert(0,str(PLATFORM_ROOT))

from integrations.common.topic_client import Transport, TopicError, load_settings, topic_uuid


class CapabilityVault:
    """One encrypted credential per operation, using server-manager's master key.

    Exclusive creation avoids read/modify/write races in the shared server vault.
    Neither capabilities nor their hashes are returned to the CLI output.
    """
    def __init__(self, root=None, cipher=None):
        self.root = Path(root or Path.home() / '.relay-desk/operation-capabilities')
        self.cipher = cipher

    def _cipher(self):
        if self.cipher is None:
            skill = Path(os.environ.get('RELAY_SERVER_MANAGER_DIR', '').strip()
                         or os.environ.get('SERVER_MANAGER_SKILL_DIR', '').strip()
                         or Path.home() / '.agents' / 'skills' / 'server-manager')
            sys.path.insert(0, str(skill))
            try:
                import credman
                with redirect_stdout(io.StringIO()):
                    self.cipher = credman._ensure_key()
            except (Exception, SystemExit):
                raise TopicError('capability_vault_unavailable') from None
            finally:
                sys.path.remove(str(skill))
        return self.cipher

    def _path(self, agent, operation_id):
        if not re.fullmatch(r'[a-z0-9][a-z0-9._-]{0,63}', agent):
            raise TopicError('invalid_agent')
        return self.root / agent / (str(uuid.UUID(operation_id)) + '.credential')

    def load(self, agent, operation_id):
        path = self._path(agent, operation_id)
        try:
            raw = path.read_bytes()
            if len(raw) > 4096: raise ValueError()
            record = json.loads(self._cipher().decrypt(raw))
            cap = record['capability']
            if record['agent'] != agent or record['operation_id'] != str(uuid.UUID(operation_id)):
                raise ValueError()
            if not isinstance(cap,str) or not re.fullmatch(r'[0-9a-f]{64}',cap): raise ValueError()
            return cap
        except FileNotFoundError:
            raise TopicError('operation_capability_missing') from None
        except TopicError:
            raise
        except Exception:
            raise TopicError('operation_capability_unreadable') from None

    def create(self, agent, operation_id):
        path = self._path(agent, operation_id)
        if path.exists(): return self.load(agent, operation_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        cap = secrets.token_hex(32)
        record = {'agent':agent,'operation_id':str(uuid.UUID(operation_id)),'capability':cap}
        encrypted = self._cipher().encrypt(json.dumps(record,separators=(',',':')).encode())
        temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
        try:
            with temporary.open('xb') as handle:
                handle.write(encrypted);handle.flush();os.fsync(handle.fileno())
            temporary.chmod(0o600)
            # Atomic no-overwrite publication; concurrent creators adopt the winner.
            try: os.link(temporary,path)
            except FileExistsError: return self.load(agent,operation_id)
            return cap
        finally:
            temporary.unlink(missing_ok=True)


def request_key(operation_id, command, request_id):
    if not request_id or len(request_id)>200: raise TopicError('request_id_required')
    return 'resource:' + hashlib.sha256((operation_id+'\n'+command+'\n'+request_id).encode()).hexdigest()


def run(args, transport, vault):
    operation_id = str(uuid.UUID(args.operation_id))
    cap = vault.create(args.agent,operation_id) if args.command=='create' else vault.load(args.agent,operation_id)
    headers = {'X-Operation-Capability':cap}
    if args.command=='create':
        topic = topic_uuid(args.topic,transport.settings)
        return transport.request('POST','/v1/operations',{'operation_id':operation_id,
            'topic_id':topic,'capability_sha256':hashlib.sha256(cap.encode('ascii')).hexdigest()},
            headers=headers,idempotency_key=request_key(operation_id,'create',operation_id))
    if args.command=='show':
        return transport.request('GET','/v1/operations/'+operation_id,headers=headers)
    if args.command=='acquire':
        # Reuse the SAME request-id after a timeout, including after a chat restart.
        # Changing the resources under that ID is rejected by the server.
        resources=json.loads(Path(args.resources_file).read_text(encoding='utf-8-sig'))
        if not isinstance(resources,list) or not resources: raise TopicError('invalid_resources')
        return transport.request('POST','/v1/resource-leases/acquire',
            {'operation_id':operation_id,'resources':resources,'lease_seconds':args.seconds},
            headers=headers,idempotency_key=request_key(operation_id,'acquire',args.request_id))
    lease_id=str(uuid.UUID(args.lease_id))
    path='/v1/resource-leases/'+lease_id
    if args.fence < 1: raise TopicError('invalid_fence')
    if args.command=='validate':
        return transport.request('GET',path+'?fencing_token='+str(args.fence),headers=headers)
    body={'fencing_token':args.fence}
    if args.command=='renew': body['lease_seconds']=args.seconds
    return transport.request('POST',path+'/'+args.command,body,headers=headers,
        idempotency_key=request_key(operation_id,args.command,args.request_id))


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--agent',default='codex')
    p.add_argument('--protected',action='store_true')
    children=p.add_subparsers(dest='command',required=True)
    for name in ('create','show','acquire','validate','renew','release'):
        sub=children.add_parser(name)
        sub.add_argument('--operation-id',required=True,help='Stable logical operation UUID; reusable across chats')
        if name=='create': sub.add_argument('--topic',required=True)
        if name in ('acquire','renew','release'):
            sub.add_argument('--request-id',required=True,help='Reuse this exact ID and arguments after an ambiguous response')
        if name=='acquire': sub.add_argument('--resources-file',required=True,help='JSON array of kind/key/mode objects')
        if name in ('acquire','renew'): sub.add_argument('--seconds',type=int,default=60)
        if name in ('validate','renew','release'):
            sub.add_argument('--lease-id',required=True)
            sub.add_argument('--fence',required=True,type=int)
    args=p.parse_args(argv)
    try:
        transport=Transport(args.agent,settings=load_settings(),protected=args.protected)
        result=run(args,transport,CapabilityVault())
        print(json.dumps({'ok':True,'data':result},ensure_ascii=False),flush=True)
        return 0
    except (TopicError,OSError,ValueError) as error:
        code=error.code if isinstance(error,TopicError) else 'invalid_operation_input'
        print(json.dumps({'ok':False,'error':{'code':code}}),flush=True)
        return 1


if __name__=='__main__': raise SystemExit(main())

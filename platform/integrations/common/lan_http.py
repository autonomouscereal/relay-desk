"""Opt-in no-login HTTPS transport. Does not install or invoke any hook."""
import hashlib
import os
from pathlib import Path
import ssl
import urllib.error
import urllib.parse
import urllib.request

def enabled():
    return os.environ.get('RELAY_DESK_LAN_DECLARED_IDENTITY')=='1'

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,request,fp,code,msg,headers,newurl):
        fp.close()
        raise urllib.error.HTTPError(request.full_url,code,'LAN API redirect refused',headers,None)

def open_request(request,timeout):
    parsed=urllib.parse.urlsplit(request.full_url)
    configured=urllib.parse.urlsplit(os.environ.get('RELAY_DESK_LAN_ORIGIN','').strip()).hostname
    allowed={'127.0.0.1','localhost'}|({configured} if configured else set())
    if parsed.scheme!='https' or parsed.hostname not in allowed or parsed.username or parsed.password:
        raise ValueError('Explicit LAN mode requires the configured LAN HTTPS origin')
    ca=os.environ.get('RELAY_DESK_CA_FILE') or os.environ.get('SSL_CERT_FILE')
    if not ca:raise ValueError('Explicit LAN mode requires a per-process public CA file')
    try:
        from .native_profile_dispatch import PIN
    except ImportError:  # file-loaded native hooks use the same common directory
        from native_profile_dispatch import PIN
    pem=Path(ca).read_text(encoding='ascii')
    if not PIN or hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()!=PIN:
        raise ValueError('Reviewed public certificate pin required')
    # Bind TLS to these exact validated bytes; never reopen the mutable CA path.
    context=ssl.create_default_context(cadata=pem)
    context.minimum_version=ssl.TLSVersion.TLSv1_2
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),urllib.request.HTTPSHandler(context=context),NoRedirect())
    return opener.open(request,timeout=timeout)

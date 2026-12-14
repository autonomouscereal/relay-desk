"""Run coordd with TLS in a container, without putting credentials in argv or the image.

Settings are COORD_* environment variables. COORD_SETTINGS_FILE may name a JSON object of COORD_* keys (for
example a mounted secret holding COORD_DATABASE_DSN, COORD_ADMIN_TOKEN and COORD_TOKEN_DERIVATION_SECRET);
its values override the environment. The certificate and key paths default to Docker secret mounts.
"""
import json
import os
import ssl
from pathlib import Path

settings_file = os.environ.get("COORD_SETTINGS_FILE", "").strip()
if settings_file:
    settings = json.loads(Path(settings_file).read_text(encoding="utf-8"))
    if not isinstance(settings, dict):
        raise RuntimeError("COORD_SETTINGS_FILE must hold a JSON object")
    for key, value in settings.items():
        if not key.startswith("COORD_"):
            raise RuntimeError("COORD_SETTINGS_FILE may hold COORD_* keys only")
        os.environ[key] = str(value)

context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.minimum_version = ssl.TLSVersion.TLSv1_2
context.load_cert_chain(os.environ.get("COORD_TLS_CERT_FILE", "/run/secrets/relay.crt"),
                        os.environ.get("COORD_TLS_KEY_FILE", "/run/secrets/relay.key"))

host = os.environ.get("COORD_HOST", "0.0.0.0").strip() or "0.0.0.0"
port = int(os.environ.get("COORD_PORT", "27831"))
# This process terminates TLS itself. Development identity headers never run behind it.
os.environ.update({"COORD_HOST": host, "COORD_PORT": str(port), "COORD_TLS_TERMINATED": "1",
                   "COORD_DEV_IDENTITY_HEADERS": "0"})
os.environ.setdefault("COORD_AUTO_MIGRATE", "0")
os.environ.setdefault("COORD_ACCESS_LOG", "0")

from aiohttp import web  # noqa: E402  (after the environment is final)

from backend.app import create_app  # noqa: E402

web.run_app(create_app(), host=host, port=port, ssl_context=context, access_log=None, print=None)

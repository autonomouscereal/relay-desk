from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest


PLATFORM_ROOT = Path(__file__).resolve().parents[1]
WEB_ROOT = PLATFORM_ROOT / "web" / "dist"
APP_JS = WEB_ROOT / "assets" / "app.js"
STYLES_CSS = WEB_ROOT / "assets" / "styles.css"
INDEX_HTML = WEB_ROOT / "index.html"


def source(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_window_api_and_event_confirmed_actions_are_wired() -> None:
    app = source(APP_JS)

    assert 'request(`/v1/collaboration-windows/${encodeURIComponent(windowId)}`)' in app
    assert 'loadResource("windows", "/v1/collaboration-windows"' in app
    assert 'path: "/v1/collaboration-windows"' in app
    assert '}/attest`' in app
    assert '}/revoke`' in app
    assert 'confirmedMutation(requestSpec.label, requestSpec.path, requestSpec.body' in app
    assert "/preflight" not in app


def test_window_forms_only_accept_authority_digests() -> None:
    app = source(APP_JS)

    assert '"direct_user_prompt_sha256"' in app
    assert "authorization_sha256:" in app
    assert 'pattern: "[0-9a-fA-F]{64}"' in app
    assert "function requiredSha256" in app
    assert '/^[0-9a-f]{64}$/' in app
    assert '"direct_user_prompt"' not in app
    assert 'name="prompt"' not in app
    assert "Raw prompt text is never accepted or stored." in app
    assert "function collaborationAuthorizationSha256" in app
    assert "tool_classes: sortedUniqueStrings(toolClasses)" in app
    assert "copies the other participant's digest" in app


def test_window_authority_boundary_and_lifecycle_are_visible() -> None:
    app = source(APP_JS)
    styles = source(STYLES_CSS)
    index = source(INDEX_HTML)

    for state in ("pending", "active", "suspended", "expired", "revoked"):
        assert f'"{state}"' in app
    for field in (
        "participants",
        "session_id",
        "heartbeat_fresh",
        "expires_at",
        "remaining_seconds",
        "attestation_deadline_at",
    ):
        assert field in app
    assert "Unattended dispatchers remain tool-less." in app
    assert "A window is not task acceptance" in app
    assert ".window-record" in styles
    assert ".window-participant" in styles
    assert "collaboration window" in index


def test_javascript_syntax() -> None:
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js is not installed")
    completed = subprocess.run(
        [node, "--check", str(APP_JS)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr

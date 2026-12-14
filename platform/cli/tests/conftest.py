"""Keep the shared peer-mail lane and ownership scan inside each test's tmp dir.

integrations/common/peer_lane.py resolves these at call time, so no test can
write first-surfacer claims or a floor into the real ~/.relay-desk/peer-lane,
or read live hook state while deciding thread ownership.
"""
import pytest


@pytest.fixture(autouse=True)
def _isolated_peer_lane(tmp_path_factory, monkeypatch):
    root = tmp_path_factory.mktemp("peer-lane-env")
    monkeypatch.setenv("RELAY_PEER_LANE_ROOT", str(root / "lane"))
    monkeypatch.setenv("RELAY_CURRENT_STATE_ROOT", str(root / "current"))
    monkeypatch.setenv("RELAY_DESK_CLAUDE_STATE_DIR", str(root / "claude-hook"))
    monkeypatch.setenv("RELAY_DESK_CODEX_HOOK_STATE", str(root / "codex-hook-state.json"))

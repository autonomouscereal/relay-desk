import importlib.util
from pathlib import Path
import sys

import pytest

SPEC = importlib.util.spec_from_file_location("git_collaboration", Path(__file__).parents[1] / "git_collaboration.py")
gc = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gc)


@pytest.fixture
def repo(tmp_path):
    path = tmp_path / "project"
    path.mkdir()
    gc.git(path, "init", "-b", "main")
    gc.git(path, "config", "user.name", "Collaboration test")
    gc.git(path, "config", "user.email", "test@localhost")
    (path / "shared.txt").write_text("one\ntwo\nthree\n")
    (path / ".gitignore").write_text("__pycache__/\noperator-local.txt\n")
    gc.git(path, "add", "shared.txt", ".gitignore")
    gc.git(path, "commit", "-m", "baseline")
    gc.initialize(path)
    return path


def commit(worker, filename, content):
    path = Path(worker["path"])
    (path / filename).write_text(content)
    gc.git(path, "add", filename)
    gc.git(path, "commit", "-m", "worker change")


PASS = [[sys.executable, "-c", "print('validated')"]]


def test_two_agents_merge_and_preserve_source_edits(repo):
    (repo / "shared.txt").write_text("user's unfinished work\n")
    first = gc.start(repo, "codex", "feature", "root")
    second = gc.start(repo, "claude", "feature", "peer")
    assert first["path"] != second["path"]
    assert gc.start(repo, "codex", "feature", "root")["resumed"]
    commit(first, "codex.txt", "codex\n")
    commit(second, "claude.txt", "claude\n")
    gc.promote(repo, first["branch"], PASS)
    result = gc.promote(repo, second["branch"], PASS)
    best = Path(result["best_path"])
    assert (best / "codex.txt").read_text() == "codex\n"
    assert (best / "claude.txt").read_text() == "claude\n"
    assert (repo / "shared.txt").read_text() == "user's unfinished work\n"


def test_conflict_keeps_best(repo):
    first = gc.start(repo, "codex", "feature", "root")
    second = gc.start(repo, "claude", "feature", "peer")
    commit(first, "shared.txt", "codex\n")
    commit(second, "shared.txt", "claude\n")
    prior = gc.promote(repo, first["branch"], PASS)["best_commit"]
    with pytest.raises(gc.CollaborationError, match="Candidate retained"):
        gc.promote(repo, second["branch"], PASS)
    assert gc.status(repo)["best_commit"] == prior


def test_failed_check_and_dirty_worker_do_not_publish(repo):
    worker = gc.start(repo, "codex", "feature", "root")
    before = gc.status(repo)["best_commit"]
    commit(worker, "feature.txt", "feature\n")
    with pytest.raises(gc.CollaborationError, match="Publication stopped"):
        gc.promote(repo, worker["branch"], [[sys.executable, "-c", "raise SystemExit(2)"]])
    assert gc.status(repo)["best_commit"] == before
    (Path(worker["path"]) / "unfinished.txt").write_text("preserve me")
    with pytest.raises(gc.CollaborationError, match="uncommitted"):
        gc.promote(repo, worker["branch"], PASS)


def test_dirty_best_and_mutating_check_rejected(repo):
    worker = gc.start(repo, "codex", "feature", "root")
    commit(worker, "feature.txt", "feature\n")
    best = Path(gc.status(repo)["best_path"])
    before = gc.status(repo)["best_commit"]
    with pytest.raises(gc.CollaborationError, match="Validation changed"):
        gc.promote(repo, worker["branch"], [[sys.executable, "-c", "open('shared.txt','w').write('oops')"]])
    assert gc.status(repo)["best_commit"] == before
    (best / "shared.txt").write_text("user edit")
    with pytest.raises(gc.CollaborationError, match="user changes"):
        gc.promote(repo, worker["branch"], PASS)
    assert (best / "shared.txt").read_text() == "user edit"


def test_new_session_is_isolated_and_storage_not_nested(repo):
    a = gc.start(repo, "codex", "feature", "session-a")
    b = gc.start(repo, "codex", "feature", "session-b")
    assert a["branch"] != b["branch"]
    assert repo not in Path(a["path"]).parents


def test_reject_empty_checks(repo):
    with pytest.raises(gc.CollaborationError, match="at least one"):
        gc.promote(repo, "main", [])


def test_concurrent_promotion_requires_revalidation(repo, monkeypatch):
    first = gc.start(repo, "codex", "feature", "root")
    second = gc.start(repo, "claude", "feature", "peer")
    commit(first, "codex.txt", "codex\n")
    commit(second, "claude.txt", "claude\n")
    original = gc.run
    def publish_during_check(argv, cwd, timeout=120):
        if argv == ["publish-peer-during-check"]:
            gc.promote(repo, second["branch"], PASS)
            return "peer advanced best while this candidate was tested"
        return original(argv, cwd, timeout)
    monkeypatch.setattr(gc, "run", publish_during_check)
    with pytest.raises(gc.CollaborationError, match="Best changed during validation"):
        gc.promote(repo, first["branch"], [["publish-peer-during-check"]])
    best = Path(gc.status(repo)["best_path"])
    assert (best / "claude.txt").exists()
    assert not (best / "codex.txt").exists()
    gc.promote(repo, first["branch"], PASS)
    assert (best / "codex.txt").exists()


def test_ignored_user_file_is_never_overwritten(repo):
    worker = gc.start(repo, "codex", "feature", "root")
    path = Path(worker["path"])
    (path / "operator-local.txt").write_text("new tracked version")
    gc.git(path, "add", "--force", "operator-local.txt")
    gc.git(path, "commit", "-m", "start tracking formerly ignored path")
    best = Path(gc.status(repo)["best_path"])
    (best / "operator-local.txt").write_text("operator's original contents")
    before = gc.status(repo)["best_commit"]
    with pytest.raises(gc.CollaborationError, match="Publication stopped"):
        gc.promote(repo, worker["branch"], PASS)
    assert gc.status(repo)["best_commit"] == before
    assert (best / "operator-local.txt").read_text() == "operator's original contents"

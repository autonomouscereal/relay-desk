#!/usr/bin/env python3
"""Isolated agent branches and a tested, fast-forward-only user checkout.

No persistent file claims and no automatic staging, reset, stash or deletion.
Git refs/config are the state; normal Git index/ref locks arbitrate publication.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid


class CollaborationError(RuntimeError):
    pass


def run(argv, cwd, timeout=120):
    result = subprocess.run(argv, cwd=cwd, text=True, encoding="utf-8",
                            errors="replace", capture_output=True, timeout=timeout)
    if result.returncode:
        raise CollaborationError(f"Command failed ({result.returncode}): {argv!r}\n"
                                 f"{result.stdout[-6000:]}{result.stderr[-6000:]}")
    return result.stdout.strip()


def git(repo, *args):
    return run(["git", "-c", "core.quotepath=false", *map(str, args)], repo)


def root(repo):
    return Path(git(repo, "rev-parse", "--show-toplevel")).resolve()


def common(repo):
    return Path(git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")).resolve()


def config(repo, key):
    result = subprocess.run(["git", "config", "--local", "--get", "agentCollaboration." + key],
                            cwd=repo, text=True, capture_output=True)
    return result.stdout.strip() if result.returncode == 0 else ""


def clean(repo):
    return not git(repo, "status", "--porcelain", "--untracked-files=all")


def slug(value):
    text = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")[:50]
    if not text:
        raise CollaborationError("Agent and task names must contain letters or digits")
    return text


def worktrees(repo):
    result = []
    for block in git(repo, "worktree", "list", "--porcelain").split("\n\n"):
        item = {}
        for line in block.splitlines():
            key, _, value = line.partition(" ")
            item[key] = value
        if item:
            result.append(item)
    return result


def initialize(repo, base="HEAD", directory=None):
    repo = root(repo)
    existing = config(repo, "displayPath")
    if existing:
        return status(repo)
    source = git(repo, "rev-parse", "--verify", "--end-of-options", base + "^{commit}")
    identity = hashlib.sha256(str(common(repo)).casefold().encode()).hexdigest()[:10]
    workspace_root = Path(directory).resolve() if directory else repo.parent / ".agent-worktrees" / (repo.name + "-" + identity)
    # Worktrees must be outside every existing checkout, including linked ones.
    for item in worktrees(repo):
        parent = Path(item["worktree"]).resolve()
        if workspace_root == parent or parent in workspace_root.parents:
            raise CollaborationError("Worktree storage must be outside existing checkouts")
    display = workspace_root / "best"
    branch = "codex/validated"
    if display.exists():
        raise CollaborationError(f"Refusing to reuse unregistered path: {display}")
    if any(item.get("branch") == "refs/heads/" + branch for item in worktrees(repo)):
        raise CollaborationError("codex/validated is already checked out; inspect Git worktrees")
    workspace_root.mkdir(parents=True, exist_ok=True)
    git(repo, "worktree", "add", "-b", branch, display, source)
    git(repo, "config", "--local", "agentCollaboration.displayPath", display)
    git(repo, "config", "--local", "agentCollaboration.workspaceRoot", workspace_root)
    git(repo, "config", "--local", "agentCollaboration.integrationBranch", branch)
    return status(repo)


def settings(repo):
    display = config(repo, "displayPath")
    workspace_root = config(repo, "workspaceRoot")
    branch = config(repo, "integrationBranch")
    if not all((display, workspace_root, branch)):
        raise CollaborationError("Run init for this repository first")
    display = Path(display).resolve()
    if common(display) != common(repo):
        raise CollaborationError("Display checkout belongs to a different repository")
    if git(display, "symbolic-ref", "--short", "HEAD") != branch:
        raise CollaborationError("Display checkout changed branch; restore it deliberately")
    return display, Path(workspace_root).resolve(), branch


def status(repo):
    display, workspace_root, branch = settings(repo)
    return {"ok": True, "best_path": str(display), "best_commit": git(display, "rev-parse", "HEAD"),
            "integration_branch": branch, "best_clean": clean(display),
            "workspace_root": str(workspace_root), "worktrees": worktrees(repo),
            "source_has_uncommitted_changes": not clean(repo)}


def start(repo, agent, task, session=None):
    if not config(repo, "displayPath"):
        initialize(repo)
    display, workspace_root, _ = settings(repo)
    # A new anonymous invocation never takes over a prior agent workspace.
    session = session or os.getenv("CODEX_THREAD_ID") or os.getenv("CLAUDE_SESSION_ID") or str(uuid.uuid4())
    suffix = hashlib.sha256(session.encode()).hexdigest()[:12]
    branch = f"codex/work/{slug(agent)}/{slug(task)}-{suffix}"
    for item in worktrees(repo):
        if item.get("branch") == "refs/heads/" + branch:
            return {"ok": True, "resumed": True, "branch": branch, "path": item["worktree"],
                    "best_path": str(display)}
    path = workspace_root / "workers" / slug(agent) / (slug(task) + "-" + suffix)
    if path.exists():
        raise CollaborationError(f"Refusing to reuse unrelated existing path: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    git(repo, "worktree", "add", "-b", branch, path, git(display, "rev-parse", "HEAD"))
    return {"ok": True, "resumed": False, "branch": branch, "path": str(path), "best_path": str(display)}


def promote(repo, branch, checks, timeout=300):
    if not checks or any(not check or any(not isinstance(a, str) or not a for a in check) for check in checks):
        raise CollaborationError("Supply at least one reviewed validation command as a JSON argv array")
    display, workspace_root, _ = settings(repo)
    if not clean(display):
        raise CollaborationError("Best checkout has user changes; publication leaves them untouched")
    source = git(repo, "rev-parse", "--verify", "--end-of-options", branch + "^{commit}")
    for item in worktrees(repo):
        if item.get("branch") == "refs/heads/" + branch and not clean(Path(item["worktree"])):
            raise CollaborationError("Worker has uncommitted changes; commit intended files explicitly before promotion")
    before = git(display, "rev-parse", "HEAD")
    candidate = workspace_root / "candidates" / str(uuid.uuid4())
    candidate.parent.mkdir(parents=True, exist_ok=True)
    git(repo, "worktree", "add", "--detach", candidate, before)
    try:
        git(candidate, "-c", "user.name=Agent Collaboration", "-c", "user.email=agents@localhost",
            "merge", "--no-overwrite-ignore", "--no-ff", "--no-edit", source)
        tested = git(candidate, "rev-parse", "HEAD")
        evidence = []
        for check in checks:
            output = run(check, candidate, timeout=timeout)
            evidence.append({"argv": check, "output": output[-8000:]})
        # Checks are allowed to create ignored caches, not alter the tested tree.
        if not clean(candidate) or git(candidate, "rev-parse", "HEAD") != tested:
            raise CollaborationError("Validation changed candidate files or commit; commit and retest deliberately")
        if not clean(display) or git(display, "rev-parse", "HEAD") != before:
            raise CollaborationError("Best changed during validation; retry to merge and test the new combined version")
        git(display, "merge", "--no-overwrite-ignore", "--ff-only", "--no-edit", tested)
        # A concurrent divergent publish is rejected by Git's ref/index locking.
        result = {"ok": True, "best_path": str(display), "best_commit": tested,
                  "previous_commit": before, "source_commit": source,
                  "candidate_path": str(candidate), "checks": evidence}
        receipt_dir = common(repo) / "agent-collaboration" / "receipts"
        receipt_dir.mkdir(parents=True, exist_ok=True)
        receipt = receipt_dir / (tested + ".json")
        receipt.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        result["receipt"] = str(receipt)
        return result
    except (CollaborationError, subprocess.TimeoutExpired) as exc:
        raise CollaborationError(f"Publication stopped; best kept intact. Candidate retained at {candidate}.\n{exc}") from exc


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", default=".")
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init", help="Create the best checkout from committed code")
    init.add_argument("--base", default="HEAD")
    init.add_argument("--directory")
    worker = commands.add_parser("start", help="Create or resume one exact agent/task/session worktree")
    worker.add_argument("--agent", required=True)
    worker.add_argument("--task", required=True)
    worker.add_argument("--session")
    commands.add_parser("status")
    publish = commands.add_parser("promote", help="Merge in isolation, validate, then publish by fast forward")
    publish.add_argument("--branch", required=True)
    publish.add_argument("--check-json", action="append", required=True)
    publish.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args(argv)
    try:
        repo = root(args.repo)
        if args.command == "init":
            result = initialize(repo, args.base, args.directory)
        elif args.command == "start":
            result = start(repo, args.agent, args.task, args.session)
        elif args.command == "status":
            result = status(repo)
        else:
            checks = [json.loads(check) for check in args.check_json]
            if any(not isinstance(check, list) for check in checks):
                raise CollaborationError("Each check must be a JSON argv array")
            result = promote(repo, args.branch, checks, args.timeout)
        print(json.dumps(result, indent=2))
        return 0
    except (CollaborationError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, indent=2))
        return 1


if __name__ == "__main__":
    sys.exit(main())

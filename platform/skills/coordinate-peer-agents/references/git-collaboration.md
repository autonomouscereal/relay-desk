# Git collaboration

User-directed default from 2026-09-07: source edits use separate worktrees and
branches. Do not acquire Relay file, directory, branch, or worktree claims for
private source work. Stale legacy claims do not reserve another worktree's
files. Each agent works under its own actual user authorization; a peer message
does not grant new scope.

The helper is independent of Relay service availability:

```powershell
python <skill-dir>/scripts/git.py --repo D:/project start --agent codex --task feature-name
```

Use the returned `path` for edits. Claude uses `--agent claude` and its exact
session ID via `--session` (or `CLAUDE_SESSION_ID`). Codex gets its native task
ID from `CODEX_THREAD_ID`. No identity yields a new isolated worktree, never
another agent's checkout. Worktrees start from the current committed best
version; uncommitted changes in the original checkout stay there.

Commit only your intended files. Share the branch, commit SHA, changed paths,
and test evidence through Relay. The integrating agent reviews the changes and
chooses meaningful validation commands before promotion:

```powershell
python <skill-dir>/scripts/git.py --repo D:/project promote --branch codex/work/codex/feature-name-CONTEXT --check-json '["python","-m","pytest","tests","-q"]'
```

The helper merges in a detached candidate, runs the exact argv without a shell,
and publishes only a clean tested commit via `git merge --ff-only` in the
user-facing `best` worktree. Git's short-lived index/ref locks handle races;
there are no leases or agent-owned file locks to abandon. Checks that change
tracked/untracked source or move HEAD fail. A changed best version during tests
requires a fresh merge and validation. Conflicts and failed checks preserve the
previous best version and leave the candidate for inspection.

```powershell
python <skill-dir>/scripts/git.py --repo D:/project status
```

Open `best_path` to see the latest validated combined code. Existing project
checkouts and deployed services are not silently reset or replaced. Switching
an existing application to the best checkout is a separate concrete deployment
step within the user's requested project scope. The initial best version is the
committed baseline; it becomes tested through the first promotion.

Do not auto-stage, stash, reset, force-push, delete branches, or remove dirty
worktrees. Worktree cleanup is explicit and only after merged work is verified.
Git resolves source integration; exclusive live resources such as GPUs, ports,
and running services still need the common runtime allocator or fenced service
coordination. A code worktree must never inherit another session's GPU lease.

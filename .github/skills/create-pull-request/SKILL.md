---
name: create-pull-request
description: "Create or update a pull request for pg_trickle. Use when: opening a new PR, fixing a garbled PR description, updating an existing PR body, or preparing a PR after finishing a feature or fix. Handles the safe body-file workflow to avoid Unicode corruption."
argument-hint: "Branch name or short description of the change (e.g. fix/scheduler-race)"
---

# Create Pull Request

Safe, Unicode-correct workflow for creating or updating GitHub pull requests in
the pg_trickle repository.  **Never use shell heredocs or `echo` for PR
bodies** — they silently corrupt Unicode (math symbols, em-dashes, etc.) and
can pick up stale content from a previous session.

## When to Use

- Opening a new pull request after completing a fix, feature, or refactor
- Repairing a garbled PR description (`gh pr edit`)
- Updating the PR body after new commits

## Prerequisites

- `gh` CLI authenticated (`gh auth status`)
- Working tree is clean or changes are committed
- Current branch is **not** `main` (never create a new branch unless the
  current branch is `main` — see AGENTS.md)

## Procedure

### Step 1 — Gather Context

Before writing the PR body, collect:

1. Check for an existing PR (`gh pr list --head <branch>`). For an existing
   PR, inspect its actual base and published head with `gh pr view <number>`;
   reconcile them with the local candidate before updating its evidence.
2. For a new PR targeting `main`, collect the candidate and fetched base:
   ```bash
   git fetch origin main
   git status --short
   git rev-parse HEAD origin/main
   git merge-base origin/main HEAD
   git log origin/main..HEAD --oneline
   git diff origin/main...HEAD --stat
   ```
   Use the actual target base for existing PRs. Do not present uncommitted
   changes or an unpublished head as the published PR diff. If tests used a
   dirty tree, identify the tested changes and do not claim clean-SHA evidence.
3. Inspect the owning GitHub issue(s) and relevant plans (acceptance criteria,
   preserved defaults/constraints, exclusions).
4. Inspect overlapping open PRs (`gh pr list --state open --limit 100`;
   paginate if truncated). Use `gh pr view <number>` and
   `gh pr diff <number>` for relevant candidates; check semantic dependencies,
   shared invariants, and fixtures, not only changed paths.

### Step 2 — Choose a Title

Format: `<type>(<scope>): <short imperative summary>` (conventional commits)

| Type | When |
|------|------|
| `feat` | New user-visible capability |
| `fix` | Bug fix |
| `perf` | Performance improvement |
| `refactor` | Internal restructure, no behaviour change |
| `test` | Tests only |
| `docs` | Documentation only |
| `chore` | Build / CI / tooling |

Keep the title under 72 characters.

### Step 3 — Write the PR Description

Use [the canonical PR template](../../pull_request_template.md) as the source
of truth; preserve its headings and checklist order rather than maintaining a
second copy here.

Under `## Testing`, record exact commands, observed counts and outcomes,
examined head/base SHAs, and any working-tree changes. Distinguish failed,
skipped, pending, not run, and not applicable with reasons. For installed
checks, identify the tested package/image and its binding to the candidate.
Select every applicable verification layer using AGENTS.md and
docs/CI_COVERAGE.md; component or light-E2E success cannot replace required
installed-extension or full-harness qualification. Never mark an unrun check
as passed or represent author self-checks as independent review. Revalidate
affected checks if the head or base changes.

### Step 4 — Write Description Using `create_file` Tool

**CRITICAL**: Use the `create_file` tool — never `echo` or a shell heredoc.

1. Delete any stale file at the target path first:
   ```bash
   rm -f /tmp/pr_<TICKETNAME>.md
   ```

2. Use **`create_file`** to write the body to `/tmp/pr_<TICKETNAME>.md`.
   The file is written in UTF-8 and read directly by `gh --body-file`, so
   Unicode characters (math symbols, em-dashes, arrows) are safe.

3. Verify the file is clean before using it:
   ```bash
   python3 -c "
   with open('/tmp/pr_<TICKETNAME>.md') as f:
       body = f.read()
   print('lines:', body.count(chr(10)))
   print('ok:', '####' not in body)
   print(body[:120])
   "
   ```

### Step 5 — Create or Update the PR

**New PR (prefer `--draft` for iterative autonomous work; mark ready with `gh pr ready` once local preflight passes and the candidate is coherent):**
```bash
gh pr create --draft \
  --title "<type>(<scope>): <summary>" \
  --body-file /tmp/pr_<TICKETNAME>.md \
  --base main
```
Once coherent and preflighted (or immediately for a focused, ready urgent fix):
```bash
gh pr ready
```

**Fix garbled description on existing PR:**
```bash
gh pr edit <number> --body-file /tmp/pr_<TICKETNAME>.md
```

### Step 6 — Verify the Live PR Body

```bash
gh pr view <number> --json body --jq '.body' | head -20
```

Confirm the first heading and a Unicode character (if any) render correctly.
If the body is garbled, re-run Step 3–5.

## Branch Rules

- **Never create a new git branch unless the current branch is `main`.**
- Branch names follow `<type>/<short-slug>`, e.g. `fix/scheduler-race`,
  `feat/window-function-diff`.

## Checklist Before Opening the PR

- [ ] `just fmt && just lint` passes with zero warnings
- [ ] `python3 -m unittest discover -s scripts -p 'test_*.py'` passes
- [ ] Every applicable verification layer passes as required by AGENTS.md and docs/CI_COVERAGE.md; non-runtime omissions and any unrun checks or limits are explicit
- [ ] Evidence identifies the examined head/base SHAs and, where applicable, the tested package/image and source binding
- [ ] `python3 scripts/ci_pr_suite.py --list` passes if a new `tests/e2e_*.rs` target was added
- [ ] No `unwrap()` / `panic!()` in non-test code paths
- [ ] All `unsafe` blocks have `// SAFETY:` comments
- [ ] PR title follows conventional commit format
- [ ] PR body follows `.github/pull_request_template.md` and was written via `create_file` tool (not heredoc / echo)
- [ ] Live PR body verified with `gh pr view`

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

1. `git log main..HEAD --oneline` — commits included in the PR (note exact head and base SHAs)
2. `git diff main --stat` — files changed
3. Owning GitHub issue(s) and relevant plans (acceptance criteria, preserved defaults/constraints, exclusions)
4. Check for an existing PR (`gh pr list --head <branch>`) and overlapping open PRs (`gh pr list --state open`) touching the same paths or fixtures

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

Follow `.github/pull_request_template.md` (preserve its headings and checklist
order). Under `## Testing`, record exact commands run, observed
pass/fail/skipped/unexecuted counts, examined head/base SHAs, and any checks
not run or still pending in CI — never claim an unrun check passed, and do not
represent author self-checks as independent review:

```markdown
## Summary

<!-- 2-4 sentences: what changed and why -->

Fixes # <!-- issue number, if applicable -->

## Changes

<!-- Bullet list of the most important changes -->
- …

## Testing

<!-- Exact commands, observed outcomes, examined head/base SHAs, and checks not run -->
- `just fmt && just lint` — <observed result>
- `just test-unit` — <observed count/result, or "not run (<reason>)">
- `just test-dvm` / `just test-integration` / `just test-light-e2e` / `scripts/run_e2e_tests.sh --test <target> --retries 0 --no-fail-fast` — <observed result, or "not run (<reason>)">

## Code review checklist
<!-- Use the checklist items from .github/pull_request_template.md -->

## Notes for reviewer

<!-- Preserved invariants/defaults, unexecuted checks or limits, independent review focus, follow-up issues -->
```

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
- [ ] `python3 -m unittest discover -s scripts -p 'test_*.py'` passes when scripts, CI, or agent metadata changed
- [ ] Relevant test tier passes (`just test-unit` / `just test-dvm` / `just test-integration` / `just test-light-e2e` / targeted `scripts/run_e2e_tests.sh` / `just test-e2e`) and any unrun checks or limits are stated explicitly
- [ ] `python3 scripts/ci_pr_suite.py --list` passes if a new `tests/e2e_*.rs` target was added
- [ ] No `unwrap()` / `panic!()` in non-test code paths
- [ ] All `unsafe` blocks have `// SAFETY:` comments
- [ ] PR title follows conventional commit format
- [ ] PR body follows `.github/pull_request_template.md` and was written via `create_file` tool (not heredoc / echo)
- [ ] Live PR body verified with `gh pr view`

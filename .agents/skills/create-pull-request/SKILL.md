---
name: create-pull-request
description: "Create or update a pull request for pg_trickle. Use when: opening a new PR, fixing a garbled PR description, updating an existing PR body, or preparing a PR after finishing a feature or fix. Handles the safe body-file workflow to avoid Unicode corruption."
argument-hint: "Branch name or short description of the change (e.g. fix/scheduler-race)"
---

# Create Pull Request

Safe, Unicode-correct workflow for creating or updating GitHub pull requests in
the pg_trickle repository. Follow [AGENTS.md](../../../AGENTS.md) as the source
of truth for authorization, task-owned branches, proportional reconciliation,
validation, draft/ready/merge gates, and completion states. CLI examples below have
equivalent permitted GitHub API/connector operations. Never use shell heredocs
or `echo` for PR bodies; use a reliable UTF-8 writer or submit the complete body
through the API/connector, then verify the published text.

## When to Use

- Delivering implementation changes by default, including direct user
  requests for a fix, feature, documentation change, or refactor; no separate
  request to commit, push, open a PR, or merge once qualified is necessary
  (see AGENTS.md).
- Creating a PR for a task-owned branch or updating its existing open PR,
  including the body and evidence after new commits.
- Repairing a garbled PR description (`gh pr edit`)

Honor explicit local-only, no-PR, PR-only, no-merge, or review-before-merge
instructions. A review-only or metadata-only request does not authorize
source changes, pushes, or merges.

## Prerequisites

- An authenticated, permitted GitHub integration (`gh auth status` when using
  the CLI).
- Identify the exact repository, target base, and task-owned branch or existing
  PR head. For metadata-only work, no checkout or source change is required.
- When publishing implementation, verify the committed candidate and keep
  unrelated working-tree changes out of delivery; see AGENTS.md.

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
3. Inspect the owning GitHub issue(s), if any, and relevant plans (acceptance
   criteria, preserved defaults/constraints, exclusions). A direct user
   implementation request does not require an issue.
4. As appropriate to the scope and risk per AGENTS.md, inspect relevant open
   PRs (`gh pr list --state open --limit 100`; paginate if truncated).
   Use `gh pr view <number>` and `gh pr diff <number>` or equivalents for
   relevant candidates; check semantic dependencies, shared invariants, and
   fixtures, not only changed paths.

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

Use [the canonical PR template](../../../.github/pull_request_template.md) as the source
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

### Step 4 — Prepare and Verify the UTF-8 Description

Use a fresh, uniquely named temporary file with a reliable file-writing tool,
then read it back and verify line breaks, Unicode, and the absence of stale
content. Pass it with `gh pr create --body-file <file>` or
`gh pr edit <number> --body-file <file>`. Do not require a particular
file-writing tool; an equivalent GitHub API/connector that submits the complete
UTF-8 body is also acceptable.

### Step 5 — Create or Update the PR

For implementation delivery, commit task-related changes and push the
task-owned branch according to AGENTS.md. Do not stop after printing commands
or wait for separate authorization. Verify the published head, and reuse its
existing open PR if present.

**New PR (draft-first for iterative autonomous work; follow AGENTS.md for
preflight and infrastructure-blocked delivery):**
```bash
gh pr create --draft \
  --title "<type>(<scope>): <summary>" \
  --body-file <verified-body-file> \
  --base <intended-base>
```
Mark ready with `gh pr ready` or equivalent only when the readiness criteria
in AGENTS.md are satisfied. If infrastructure prevents required local
preflight, apply its draft/equivalent-evidence policy; do not mistake an
absent or skipped workflow for a pass.

**Update the existing PR after new commits or to correct its description:**
```bash
gh pr edit <number> --body-file <verified-body-file>
```

### Step 6 — Verify the Live PR Body

```bash
gh pr view <number> --json body --jq '.body'
```

Read back the entire published body (or use the equivalent API/connector).
Confirm headings, line breaks, Unicode, current candidate evidence, and
absence of stale content. If garbled or stale, correct and verify again.

### Step 7 — Qualify and Merge Autonomously

Follow the autonomous merge section in AGENTS.md. Monitor the current
candidate, resolve relevant failures and blocking review feedback, and
verify the applicable qualification, independent review requirements,
current head/base, and branch protections. Evaluate changes to authorization,
qualification, or security policy against the trusted target base, not the
candidate's own policy. Follow AGENTS.md for base freshness and concurrent
merges; a head-SHA guard alone does not protect the base. When qualified,
merge without a separate confirmation using the permitted method or merge
queue; require the verified head SHA and never use administrative overrides.
Verify the PR is merged into the intended base. If a gate remains blocked,
record the exact outstanding requirement and next action on the PR.

## Branch Rules

- Follow the task-owned branch and unrelated-work protection rules in
  AGENTS.md. Metadata-only updates do not require changing branches.
- Branch names follow `<type>/<short-slug>`, e.g. `fix/scheduler-race`,
  `feat/window-function-diff`.

## Checklist Before Opening the PR

- [ ] Applicable preflight is run and recorded per AGENTS.md; draft delivery with infrastructure-blocked checks follows its exception and is not a validation verdict
- [ ] Verification layers are selected per AGENTS.md and docs/CI_COVERAGE.md; non-runtime omissions and blocked, failed, skipped, or pending checks are explicit
- [ ] Evidence identifies the examined head/base SHAs and, where applicable, the tested package/image and source binding
- [ ] `python3 scripts/ci_pr_suite.py --list` passes if a new `tests/e2e_*.rs` target was added
- [ ] No `unwrap()` / `panic!()` in non-test code paths
- [ ] All `unsafe` blocks have `// SAFETY:` comments
- [ ] PR title follows conventional commit format
- [ ] PR body follows `.github/pull_request_template.md` and was reliably submitted as UTF-8 (not heredoc / echo)
- [ ] Entire live PR body verified with `gh pr view` or equivalent

---
name: aase-resume
description: Recover an interrupted engineering objective from project records and actual state. Use after context loss, session replacement, handoff or resumption when ownership, revisions or evidence may have changed.
---

# Recover the work, then act

## Rebuild the current state

Read current project instructions and required policies. Recover the authorized
objective, acceptance conditions, boundaries, budget and stop conditions from the
owning record. Use a handoff as navigation, then verify it against current code,
branches, issues, PRs and check results. A session summary is not authoritative
evidence that an action completed.

Inspect uncommitted work and active assignments before creating another worker or
editing overlapping files. A stale timestamp, expired session or missing heartbeat
does not by itself prove the previous worker stopped. Use the existing
coordination mechanism to confirm a single authoritative owner and establish
that conflicting execution has stopped, relinquished the scope or is enforceably
excluded from affecting it. Use an atomic claim or transfer with an enforced
generation/fence where supported; an unenforced assignment or token is not a lock.
Otherwise resolve contested ownership through the authorized coordinator or
maintainer. Do not self-assign contested work or create a new lock service.
If ownership remains ambiguous, block overlapping mutations and integration,
record the blocker and resumption condition, and continue unaffected authorized
work. Reconfirm ownership before shared mutations and integration.

## Reconcile evidence and obligations

Identify the actual current revision and what changed since the last examined
baseline. Distinguish integrated work, unmerged work, disposable experiments and
reported work that cannot be verified. Preserve useful work and evidence; do not
reset, delete or overwrite it merely to get a clean start.

Map remaining acceptance obligations to valid evidence and gaps. Revalidate checks
affected by changed code, base, environment or reviewer scope. Reuse unchanged
observations only within their documented limits. Reload changed governing policy.

## Resume within existing authority

Select the next ready action that advances or de-risks the original outcome.
Ordinary authorized scope does not require new approval because a session ended.
Respect interruption, changed instructions, exhausted budgets and actual permission
limits. If the requested action exceeds existing authority, state the concrete
decision needed and continue unaffected work.

Update the existing record only where material state changed: current revision,
ownership, outstanding acceptance, valid evidence, blocker and next action. Then
act if authorized. If no defensible action is ready, record the dependency and
resumption condition. Do not create a duplicate objective or imply that this skill
can run in the background without an actual scheduler.

Return a concise recovered state, next action taken or precise blocker, and any
evidence invalidated. Keep private transcripts and credentials out of durable
public records.

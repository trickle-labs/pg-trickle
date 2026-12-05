---
name: aase-review
description: Independently review a software change and the evidence supporting it. Use before integration or acceptance, when a correctness claim is doubtful, or when rules, tests or checkers change.
---

# Review the actual change

## Establish independence and scope

If you authored the change or are carrying its implementation reasoning, identify
this as self-review and obtain a separate reviewer where independence is required.
Read current project instructions, mandatory policies, the authorized objective,
acceptance conditions and affected contracts. Pin the examined head and base or
equivalent artifact identity. Identify any mismatch with the supplied evidence.

Recover the minimum handoff from the existing issue/PR: governing acceptance
contract and applicable constraints, actual diff and exact head/base, affected
behavioral paths, known risks and unresolved questions, review scope and budget,
executed checks with actual results and evidence locations (including missing,
failed or stale checks), and the contract/reference/examples from which an
independent expectation can be derived. Inspect these rather than accept a
persuasive summary; if required inputs cannot be recovered, report the affected
claim as blocked. No separate handoff document is required.

Use read-only access to shared work. Reproductions may write to authorized isolated
scratch. Do not change shared code, expected results, permissions or policy while
reviewing. A request for review does not authorize merge or a formal approval
on behalf of another person.

## Derive expectations

Derive required behavior from the contract and relevant external specification,
not just from what the implementation admits. Where practical, establish those
expectations before relying on the author's implementation explanation or
preferred solution. Inspect the actual diff and normal caller path. Consider
boundaries, failure, cancellation, retry, resource use, security and compatibility
where relevant. Scope review to material risks.

Check whether expected results reuse the production implementation, fixtures
pretend to be observations, or assertions miss reachable failure paths. Inspect
whether the required jobs actually ran against the relevant revision. New sessions,
model agreement and green CI alone do not establish semantic independence.

Attempt a small concrete counterexample or meaningful negative control when it
resolves a material uncertainty. Run the applicable bounded checks with actual
commands and outcomes. Do not claim execution if a tool, service or credential
was unavailable. Report a suspicion separately from a reproduced defect.

## Report a decision someone can use

For each material finding give impact, exact location, examined revision,
affected contract, reproduction or evidence, and the required correction. Also
state the checks run, unexamined scope and remaining uncertainty. Findings can
be absent; do not invent an issue to justify the review.

Return one scoped conclusion: required correction, missing evidence that blocks
the affected claim, or no blocking finding within the inspected scope. The last
is not a general guarantee of correctness or release readiness. State whether
independent review was actually achieved.

If the candidate changes, review the changed interaction and affected evidence.
Reuse unchanged valid observations rather than redoing unrelated work. Let the
authorized owner resolve findings and perform integration under project rules.

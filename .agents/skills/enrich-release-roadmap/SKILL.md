---
name: enrich-release-roadmap
description: "Review and improve a pg_trickle release plan using evidence from the code, tests, issues, pull requests, and shipped releases. Use when assessing release readiness, identifying roadmap gaps, reconciling planned versus completed work, or proposing scoped priorities for a future milestone. Report findings by default; edit planning documents only when requested."
---

# Enrich Release Roadmap

Identify the smallest set of evidence-backed improvements needed to deliver the
release's existing user promise. Do not invent work to fill categories. This
skill plans and reviews work; follow `AGENTS.md` for separately authorized
implementation and use `write-release-changelog` for user-facing shipped changes.

## 1. Establish scope and authority

Read the trusted target-base `AGENTS.md` and the selected review revision's
`ROADMAP.md`. Identify the exact target version, trusted base SHA, reviewed
commit SHA, and release status. For a local review record any uncommitted
changes; distinguish them from the reviewed commit. Use the requested version
or, if omitted, the current release identified by the roadmap and release
evidence. Ask a focused question if the target is ambiguous.

- Follow the target's actual links from `ROADMAP.md`, including
  `roadmap/v<VERSION>.md`, `roadmap/v<VERSION>.md-full.md`, and linked topic
  plans where they exist. Some releases link directly to release notes.
  Do not assume every version has a detailed plan or a separate effort table.
  If a link or heading is stale, locate the intended current section or
  existing plan via the version and index, record the broken reference, and
  continue. Do not treat a missing document as missing implementation.
- Read `plans/README.md` and `plans/INDEX.md` to locate existing topic plans,
  gap analyses, and status records where relevant. Do not manufacture a
  version-specific plan just because one is missing.
- Find the owning release tracker and linked issues, if present, using
  `docs/agents/issue-tracker.md`. Read their latest decisions and relevant
  comments, linked PRs, blocked-by relationships, and existing acceptance
  criteria. Reconcile the live work queue against the roadmap and the trusted
  base; a tracker is not authority to silently override accepted commitments.
- Extract the user promise, accepted work, non-goals, dependent milestones,
  explicit deferrals, stability/compatibility commitments, and exit gates.
  Flag disagreements between sources, using the trusted base and recorded
  decisions; do not silently resolve them by broadening scope.
- Distinguish a release in preparation (review remaining in-scope blockers),
  deferred or qualification-only work (review prerequisites without resuming
  it), planned/optional future work (evaluate proposals against its theme),
  and a published release (report regressions or follow-up work for an
  appropriate future target, not new scope for the published release).

A status of "preparing release", a versioned changelog heading, or an
implementation checklist does not prove that a release has shipped. Use only
verified publication dates or explicitly approved target dates. Do not resume a
deferred milestone, move optional work into a required milestone, weaken a gate,
or widen a scope freeze without an explicit owner decision. Preserve the current release constraints and the v1.0
stability contract, including its explicit non-goals and deferrals.

## 2. Reconcile evidence

Use proportionate, targeted inspection of the following sources at the
selected revision. Issues/PRs and CI are live records: record when inspected,
reconcile later changes against the reviewed SHA, and do not use later merged
work as evidence for an earlier candidate. Record unavailable or truncated
sources and their effect on confidence.

- Read the current `CHANGELOG.md` Unreleased and relevant version sections.
  Verify publication using release/tag evidence and the appropriate lineage;
  do not assume that heading order, a package version, or a merged PR proves
  a feature has shipped.
- Inspect relevant open and closed issues, merged and competing open PRs,
  current implementation, tests, support matrix, operator docs, migration
  SQL, benchmark results, and CI/qualification artifacts. Search for an
  existing owner or work item before proposing a new one; reuse its ID/link
  rather than duplicate or renumber it.
- Separate planned, implemented, verified, published, deferred, and blocked
  work. For qualification, distinguish static inspection, test definitions,
  actual test execution, and results tied to the relevant source/package or
  release candidate. A green unrelated job or historical result cannot
  satisfy a current gate. Use explicit verdicts: passed only when applicable
  evidence satisfies the condition (executed results for runtime gates;
  publication or contract evidence for documentary gates); failed when
  evidence demonstrates a violation; pending when required checks are still
  running; unverified when evidence is missing, incomplete, or stale; deferred
  when explicitly postponed; not applicable only when the governing contract
  excludes it. Record the reason and evidence for each. A required gate that
  is pending, deferred, or unverified remains unsatisfied, not waived or a
  confirmed defect. Do not equate a closed issue or a merged fix with a passing
  gate.
- Identify the specific user/operational impact, affected contract, and
  reproducible evidence for each gap. Cite paths and sections/lines at the
  reviewed ref, issue/PR URLs, or dated run/artifact links. Identify
  contradictions, evidence limits, and what would resolve them.

Do not run expensive qualification suites, destructive experiments, or
release workflows as part of a planning review. Read existing evidence and
recommend the required verification instead.

## 3. Review the quality pillars

Use all six pillars as a checklist, not a quota. Report only material gaps;
zero new items is a valid result. Consolidate overlapping findings.

| Pillar | Questions to investigate |
|--------|--------------------------|
| Correctness | Do supported query results match PostgreSQL under incremental updates, NULLs, concurrency, schema evolution, and CDC ordering? Are unsupported shapes safely and visibly handled? |
| Stability | Are committed changes durable across failure, restart, upgrade, backup/restore, and recovery? Are unsafe boundaries, privilege checks, and operational failures handled? |
| Performance | Are refresh latency, throughput, write overhead, and fallback behavior measured against an applicable baseline? |
| Scalability | Are resource bounds, change-buffer growth, memory, scheduling fairness, and high-table-count workloads tested? |
| Ease of use | Are SQL/GUC contracts, error messages, monitoring, installation, migration/runbooks, and support claims accurate and actionable? |
| Test coverage | Are relevant correctness, recovery, security, compatibility, conformance, upgrade, soak, and regression gates backed by executed evidence? |

Check security, durability, upgrade/rollback safety (or a documented safe
recovery procedure), backward compatibility, and release qualification across
all pillars. Never trade correctness or durability for performance. Prefer
differential refresh where supported and keep safe, visible FULL fallback.
Use the current `AGENTS.md` for implementation constraints instead of
duplicating coding rules in a planning skill.

## 4. Classify and prioritize

Classify findings according to their relation to accepted scope:

- **Release blocker:** a demonstrated defect or unmet required gate in the
  target's accepted scope. Distinguish an observed failure from missing
  required evidence. For a deferred milestone, identify its outstanding
  prerequisites as deferred readiness gaps, not active release work. Do not
  assign blocker status to out-of-scope improvements or explicit non-goals.
- **In-scope improvement candidate:** evidence-backed work that supports the
  release theme but is not an established blocker. Keep it a proposal until
  accepted; for a release under scope freeze, recommend it only if it fits
  the allowed categories and is necessary to the existing commitment.
- **Deferred / out of scope:** existing deferred work, optional enhancements,
  or discoveries belonging to another target. Link their current owner or
  suggest a future destination without activating or moving them.
- **Already covered / no gap:** existing verified work or an existing plan
  item needing no duplicate proposal. Note unverified existing items as
  such rather than assuming completion.

For each actionable finding, include the existing ID or a suggested ID if
genuinely new; a short title; pillar(s); classification and proposed priority
(P0/P1/P2 with rationale, preserving accepted priorities); evidence and user
impact; a concrete next action; observable acceptance criteria (including
required test environments and evidence); dependencies, risks, and public
API/catalog/GUC/migration impact; and an approximate effort range or unknown
with reason. Distinguish implementation effort from elapsed qualification
time and external waits. Do not turn qualification conditions into invented
hour estimates or declare the release ready from a planning review.

## 5. Return the review or apply authorized edits

Default to a concise, read-only report:

1. Target version, reviewed ref/SHA, status, user promise, and scope limits.
2. Existing work and relevant gate verdicts, with reasons and evidence.
   Cover every required gate for a readiness review; report missing evidence,
   authorized deferrals, and unresolved scope decisions explicitly.
3. Prioritized blockers, in-scope candidates, and deferred items, with
   acceptance criteria and existing owners; note conflicts and decisions
   needed. State when no new work is justified.
4. Recommended next actions, evidence limits, and any proposed document
   changes. Do not imply release qualification or publish release notes.

Only apply changes when the user's request explicitly authorizes roadmap or
plan edits. A request to review, assess, or suggest is read-only; do not
commit, push, create issues, or open a PR for a read-only review.

For authorized changes, follow the current `AGENTS.md` delivery rules:

- Keep `ROADMAP.md` a high-level index. Update the linked existing release
  plan or topic plan for detailed acceptance criteria and work ownership.
  If no appropriate plan exists, follow `plans/README.md` and create one
  only when needed and within the requested scope. Keep companion links and
  `plans/INDEX.md` consistent where applicable.
- Make minimal edits; preserve accepted IDs, scope, status, dates, exit
  gates, non-goals, deferrals, and historical records. Keep proposed items
  clearly separate from accepted release commitments; authorization to edit
  a document does not by itself authorize changing scope or priorities. Seek
  an owner decision for such changes. Do not update `CHANGELOG.md`, version
  numbers, or publication status as a side effect. Do not implement the proposals
  in this skill.
- Check for duplicate work, validate affected links, and review the diff
  against the original commitments. Run applicable static/metadata and
  contract checks; report any unavailable checks honestly.
- Use a task-owned branch and draft-first PR workflow. Never write directly
  to `main` or bypass qualification, review, or branch protection. Include
  the evidence, rationale, unresolved decisions, and validation results
  in the PR. Honor explicit PR-only or review-before-merge instructions.

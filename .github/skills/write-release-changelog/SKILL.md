---
name: write-release-changelog
description: "Write or revise the upcoming pg_trickle release changelog in plain, human-readable Markdown. Use when drafting release notes, summarising what's new since the last release, preparing CHANGELOG.md for a release, or simplifying technical changelog entries without losing upgrade, compatibility, or correctness information."
argument-hint: "Optional target version and release ref (e.g. 0.109.0 main); specify draft-only or finalise if needed."
---

# Write Release Changelog

Write for PostgreSQL users, database operators, and application developers who
want to know what changed, why it matters, and what they need to do. Follow the
existing plain-language style in `CHANGELOG.md`; keep technical detail
available without making readers wade through a commit log.

## 1. Establish the release scope

Read `AGENTS.md`, the current `## [Unreleased]` section and recent versioned
sections of `CHANGELOG.md`, and the package version in `Cargo.toml`. Read
`ROADMAP.md` and the relevant `roadmap/v<VERSION>.md` and
`roadmap/v<VERSION>.md-full.md` (where they exist) for context, not as proof
that a feature shipped.

- Use the requested release version and ref when provided. Otherwise infer
  the upcoming version from the package version, roadmap, changelog, and
  published releases; do not assume the latest changelog heading is published.
  The extension control file may contain a version placeholder.
- Identify the last published, non-prerelease version preceding the target
  on its release lineage. Check the release/tag and its ancestry, not just
  dates or lexical tag order. Use the actual release branch/candidate, not
  necessarily `main`. Record the baseline tag and candidate SHA.
- Inspect the committed range, excluding unrelated local changes. Use Git
  and GitHub or equivalent read tools. For example, after resolving the
  baseline and candidate refs:

  ```bash
  git status --short
  git rev-parse "$candidate"
  git merge-base --is-ancestor "$baseline" "$candidate"
  git log --format='%h %s' "$baseline..$candidate"
  git diff --stat "$baseline" "$candidate"
  git diff "$baseline" "$candidate" -- sql/ src/config/ src/api/
  ```

- If history is shallow or the release/tag cannot be verified, retrieve the
  missing history or use a permitted GitHub comparison. If still ambiguous,
  report what is missing and ask for the release boundary before editing.
  Do not silently choose an arbitrary previous tag or include open PRs.

## 2. Gather and reconcile evidence

Build a temporary inventory of candidate changes: user-visible outcome,
affected users/scenarios, issue or merged PR reference, supporting code/docs,
and any limitations or upgrade/repair actions.

- Review merged PRs and relevant actual diffs in the range, including fixes
  without changelog entries. Read the matching docs, migration SQL
  (`sql/pg_trickle--<from>--<to>.sql`), tests, and release evidence when a
  claim needs confirmation.
- Reconcile existing Unreleased bullets AND an existing target version
  section against this inventory. A prepared version heading can precede
  publication. Deduplicate overlapping fixes, exclude reverted/superseded
  work, and don't repeat already shipped changes.
- Keep planned, deferred, open-PR, and unverified features out of claims
  about what the release delivers. Keep unrelated/future Unreleased entries
  intact. Surface unresolved scope or evidence in the handoff.
- Prioritise correctness, data loss, security, availability, compatibility,
  configuration/default changes, new capabilities, and meaningful
  performance improvements. Include documentation/packaging changes that
  affect users; summarise internal refactors and test improvements only when
  they explain meaningful confidence or an operational benefit.
- Distinguish implemented behavior, specific test coverage, measured
  performance, and completed release qualification. Never infer qualification
  from a roadmap checkbox, an unexecuted test, or a green aggregate status.
  Cite measured speedups only with the workload, comparison, and conditions.
  Retain experimental/opt-in status, supported version pairs and exclusions.

## 3. Write for humans

- Start with one short paragraph explaining the release's practical benefit.
  Lead with the most important changes, not roadmap IDs or component names.
- Use short bullets with a concrete benefit or symptom first, then the
  conditions where relevant. Prefer active voice and familiar words.
  Explain acronyms such as CDC (change data capture) when first needed;
  keep exact SQL, GUC, option, error, and version identifiers in backticks.
- Group related changes by outcome instead of listing individual commits.
  Prefer a small number of meaningful bullets; don't omit an essential
  exception just to shorten a bullet.
- Use an explicit Security or Breaking changes section when applicable.
  Make required operator actions prominent in Upgrading, including who is
  affected, what action to take, and whether upgrading alone repairs
  previous results. Verify procedures against `docs/UPGRADING.md`,
  `docs/ROLLBACK_RUNBOOK.md`, installation docs and migration SQL; link to
  relevant instructions. Never invent repair commands or promise automatic
  repair, zero downtime, or compatibility without evidence.
- Keep issue/PR references and implementation-specific detail in a compact
  Detailed changes section (optionally a collapsible HTML details block).
  Preserve material facts, conditions, and references from existing entries.
  Use repository-relative links in the changelog or verified absolute links
  that also work when extracted into GitHub release notes.

Illustrative rewrite (not a claim about a particular release):

- Before: "Restore planner GUCs at owner-context delta apply boundary."
- After: "**Faster updates to dependent tables.** Restore planner settings
  after applying changes so eligible downstream refreshes can use indexes.
  See the detailed changes for the affected configuration."

## 4. Format and apply

Use the existing heading conventions and omit empty sections. For example:

```markdown
## [X.Y.Z] — Short, benefit-led title

<One short paragraph>

### What gets better

- **<Benefit>.** <What changes and when it matters.>

### Security

- <Impact, affected versions or conditions, references>

### Breaking changes

- <Who is affected and what must change>

### Stronger checks behind the scenes

- <Specific verified coverage, not a blanket guarantee>

### Upgrading

<Prerequisites, verified instructions, and required repair actions>

### Detailed changes

<details>
<summary>Technical fixes, supported cases, and recovery conditions</summary>

- <Technical change with issue/PR reference>

</details>
```

- By default, produce a draft in `CHANGELOG.md` under `## [Unreleased]`,
  or revise an existing *unpublished* target version section if that is
  already the repository's release-preparation convention. Do not move
  entries for a different release into the target.
- If explicitly asked to finalise a specified release, create or update
  exactly one `## [X.Y.Z] — Title` section and move only the confirmed
  release's Unreleased entries into it. Retain `## [Unreleased]` and all
  future entries; preserve the existing upgrade-policy preamble and prior
  published sections. Update the matching table-of-contents entry/anchor
  between the TOC markers if a heading changes or is added.
- For draft-only or review requests, return the proposed Markdown instead of
  editing. Do not rewrite published release history unless explicitly asked.
- Release automation in `.github/workflows/release.yml` extracts the version
  section from `CHANGELOG.md` up to the next `## [` heading. Keep subsections
  at level three and verify the exact target section is extracted correctly.
  Do not put important upgrade instructions outside that section.
- Do not bump versions, mark roadmap items released, create tags, or publish
  a release. Follow `AGENTS.md` for any authorised repository delivery.

## 5. Review and hand off

Before returning or delivering a draft, check that:

- Every material in-scope change is represented, deduplicated and supported
  by candidate evidence; there are no planned features presented as shipped.
- Readers can identify the primary benefits, affected environments, breaking
  changes, and required upgrade or repair steps without opening technical
  details.
- Compatibility boundaries, defaults, opt-in flags, limitations, and
  qualification status are accurate. Verify links and references.
- Only the intended section and corresponding TOC entry changed; historical
  content and unrelated Unreleased entries remain intact. Inspect
  `git diff --check` and `git diff -- CHANGELOG.md` (or equivalent).
- Reconcile the selected candidate again if its revision changed during work.

Report the version, baseline and candidate SHAs, change summary, where the
draft lives, verification performed, and any missing evidence or release
decisions. Keep this evidence in the handoff, not as scratch notes in the
public changelog. The changelog is a communication artifact, not permission
to release or a substitute for the project's release gates.

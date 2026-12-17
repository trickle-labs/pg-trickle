---
name: write-release-changelog
description: "Write or revise the upcoming pg_trickle release changelog in plain, human-readable Markdown based on Keep a Changelog 1.1.0. Use when drafting release notes, summarising what's new since the last release, preparing CHANGELOG.md for a release, or simplifying technical changelog entries without losing upgrade, compatibility, or correctness information."
argument-hint: "Optional target version and release ref (e.g. 0.109.0 main); specify draft-only or finalise if needed."
---

# Write Release Changelog

Write for PostgreSQL users, database operators, and application developers who
want to know what changed, why it matters, and what they need to do. Follow the
[Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/) as the format
and keep pg_trickle's benefit-led prose, compatibility and upgrade guidance.
Keep technical detail available without making readers wade through a commit
log.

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
- For a stable release, identify the last published stable version on the
  candidate's intended release lineage. Verify the tag, its commit and ancestry
  with Git or a GitHub comparison. On a maintenance/backport branch use the
  previous published version in that line, not the latest global release.
  Check the upgrade guide and release policy for the intended predecessor.
  Do not treat a roadmap label, changelog heading, or lexical tag order as
  proof of publication. Record the baseline tag/SHA and candidate SHA.
- If the intended predecessor is on a diverged release branch, record the
  merge base and both sides' unique commits. Compare the endpoint trees
  (`git diff "$baseline" "$candidate"`, not triple-dot), inspect patch-equivalent
  backports (`git log --left-right --cherry-mark "$baseline...$candidate"`),
  and reconcile already-published changes by actual behavior and merged PRs.
  An older ancestor alone is not a reliable public-release baseline. Check
  predecessor-only fixes for regressions or intentionally different behavior.
  Use a diverged predecessor only when the intended upgrade path and material
  semantic overlap are verified; otherwise provide a provisional draft-only
  inventory marked with the missing evidence and ask before editing or
  finalising. Never present unverified differences as new features.
- For a prerelease, default to cumulative notes since the last stable release;
  if the user requests incremental prerelease notes, use the previous
  published prerelease in that same release train, and label that scope.
  Make the prerelease status clear; never describe it as generally available.
- For the first release (after verifying there are no preceding published
  releases on the lineage), inspect the candidate tree and all reachable
  history instead of requiring a baseline tag; report the scope as initial
  release and do not manufacture a predecessor. A missing or inaccessible
  tag is not proof of a first release.
- Pin the actual release branch/candidate commit, not necessarily `main`.
  Review only work present in that candidate, not the current state of PRs
  that may have merged later.
- Inspect the committed range, excluding unrelated local changes. Use Git
  and GitHub or equivalent read tools. For example, after resolving the
  baseline and candidate refs:

  ```bash
  git status --short
  git rev-parse "$candidate"
  git merge-base "$baseline" "$candidate"
  git merge-base --is-ancestor "$baseline" "$candidate"
  git log --left-right --cherry-mark --oneline "$baseline...$candidate"
  git log --format='%h %s' "$baseline..$candidate"
  git diff --stat "$baseline" "$candidate"
  git diff "$baseline" "$candidate" -- sql/ src/config/ src/api/
  ```

- If history is shallow, retrieve the missing history or use a permitted
  GitHub comparison. A GitHub triple-dot comparison can establish ancestry
  and identify candidate changes but is not an endpoint diff for diverged tags.
  If scope is still ambiguous, report the missing evidence and ask before
  editing. For draft-only work, deliver the verified subset with explicit
  provisional status and unresolved items; do not silently choose an arbitrary
  previous tag or include open PRs.

## 2. Gather and reconcile evidence

Build a temporary inventory of candidate changes: user-visible outcome,
affected users/scenarios, issue or merged PR reference, supporting code/docs,
and any limitations or upgrade/repair actions.

- Review merged PRs and relevant actual diffs in the range, including fixes
  without changelog entries. Read the matching docs, migration SQL
  (`sql/pg_trickle--<from>--<to>.sql`), tests, and release evidence when a
  claim needs confirmation.
- Reconcile the existing Unreleased bullets **and** all entries of an existing
  target version section against this inventory. A prepared version heading
  can precede publication. For each existing entry, decide whether it belongs
  to the baseline, the candidate or future work; record uncertain items in the
  handoff. Deduplicate overlapping fixes, exclude reverted/superseded work,
  and don't repeat already shipped changes. If a target version already has
  draft notes, consolidate confirmed in-scope entries there and remove only
  their matching Unreleased copies (including in a proposed draft-only diff).
  Do not retain the same fix in two sections.
- Keep planned, deferred, open-PR, and unverified features out of claims
  about what the release delivers. For a partially completed feature, describe
  only the usable and verified behavior; explicitly label opt-in, experimental,
  internal-only or restricted scope. If nothing is usable, omit it from Added.
  Keep unrelated/future Unreleased entries intact. Surface unresolved scope or
  evidence in the handoff.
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

- Start with 2–3 short sentences (aim for 40–80 words) explaining the release's
  practical benefits. Lead with the most important changes, not roadmap IDs
  or component names. Prefer the highest-impact 3–6 themes over a feature dump.
- Use short bullets with a concrete benefit or symptom first, then the
  conditions where relevant. Prefer active voice and familiar words.
  Explain acronyms such as CDC (change data capture) when first needed;
  keep exact SQL, GUC, option, error, and version identifiers in backticks.
- Group related changes by category and user outcome instead of listing
  individual commits. Aim for one idea per bullet, 1–2 sentences and about
  15–45 words. Start with a bold, benefit-led phrase when it aids scanning.
  Combine overlapping causes and symptoms, not unrelated behaviors. Put
  long implementation details or test matrices in Detailed changes while
  keeping eligibility limits, risk and required actions visible. Use these
  targets as editorial heuristics, not reasons to omit material information.
- Use the `Security` category for vulnerabilities, and highlight breaking
  changes in their appropriate category with **Breaking change:**. Explicitly
  describe deprecations and removals, including replacements and migration
  steps when known.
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

Illustrative rewrites (not claims about a particular release):

| Technical input | Human-readable output |
| --- | --- |
| Restore planner GUCs at owner-context delta apply boundary. | **Less work refreshing dependent tables.** Restore planner settings after applying changes so eligible downstream refreshes can use indexes. |
| Fix silent downstream divergence when refresh jobs miss older buffered changes. Existing divergent tables require rebuild in dependency order. | **Prevent missed updates in dependent tables.** Affected refreshes now process changes left over from earlier jobs. Upgrading alone does not repair existing incorrect results. |
| Phase 1 adds internal catalog and reaper; opt-in public API still unimplemented. | Describe verified cleanup behavior in Changed if it affects operators; omit the planned API from Added. |

Pair the second example with the verified ordered repair procedure in Upgrading.
Never infer a numerical speedup merely from the availability of an index.

## 4. Format and apply (Keep a Changelog 1.1.0)

Use the six canonical change categories in this order, omitting empty ones:

- `Added`: new capabilities, APIs or options.
- `Changed`: changes to existing behavior, defaults, compatibility or performance.
- `Deprecated`: functionality scheduled for removal; specify the replacement
  and timeline if known.
- `Removed`: functionality no longer available, including migration impact.
- `Fixed`: corrected behavior, bugs and regressions.
- `Security`: resolved vulnerabilities and relevant security advisories.

Keep one entry per version, latest first, with linkable headings, and keep
`## [Unreleased]` above new versioned releases (do not move historical
sections as part of an upcoming-release edit). Use a verified release date in
ISO `YYYY-MM-DD` format for finalised releases. For an unpublished version,
keep the notes under Unreleased or use an explicitly undated draft heading
until the intended release date is confirmed; never invent a date.

Add a link to Keep a Changelog 1.1.0 in the introductory preamble if absent.
State whether the project follows Semantic Versioning only after verifying its
versioning policy; do not infer it from three-part version numbers. If the
policy is unclear, report that uncertainty rather than claiming compliance.

Retain a brief benefit-led release introduction and optional `Upgrading` and
`Detailed changes` subsections as pg_trickle-specific extensions. They do not
replace the canonical categories. For example (placeholders only):

```markdown
## [X.Y.Z] - YYYY-MM-DD

<Short paragraph explaining the release's benefits>

### Added

- **<Benefit>.** <New capability and when it matters.>

### Changed

- <Changed behavior, performance, or default and its impact>

### Deprecated

- <Deprecated feature, recommended replacement, removal plan if known>

### Removed

- **Breaking change:** <Removed feature, affected users and migration>

### Fixed

- <Resolved symptom, affected conditions and user impact>

### Security

- <Impact, affected versions or conditions, references>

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
  already the repository's release-preparation convention. When such a target
  section exists, reconcile it with Unreleased as described in Step 2; retain
  an undated heading until finalisation. Do not move entries for a different
  release into the target.
- If explicitly asked to finalise a specified release, create or update
  exactly one `## [X.Y.Z] - YYYY-MM-DD` section using the confirmed release
  date and move only that release's Unreleased entries into it. If the date
  is unconfirmed, keep the draft and report the missing decision. Retain
  `## [Unreleased]` and all future entries; preserve the existing upgrade-policy
  preamble (except the optional format attribution) and prior published
  sections. Update the matching table-of-contents entry/anchor between the TOC
  markers if a heading changes or is added. Do not reorder or reformat older
  published entries just to retroactively conform to the standard.
- Maintain Markdown reference definitions for `[Unreleased]` and the target
  version at the end of the file (reuse existing ones rather than duplicate
  them). Use verified GitHub comparison URLs, for example (replace placeholders):

  ```markdown
  [Unreleased]: https://github.com/trickle-labs/pg-trickle/compare/<latest-published-tag>...<release-branch>
  [X.Y.Z]: https://github.com/trickle-labs/pg-trickle/compare/<previous-tag>...<version-tag>
  ```

  For Unreleased, compare the last published release on the intended lineage
  against the actual branch carrying upcoming changes. When the predecessor
  diverged, label the three-dot comparison as branch history (not an endpoint
  diff); reconcile endpoint evidence separately in the handoff.
  For a not-yet-created release tag, link to the verified candidate SHA in a
  draft; after the tag exists, update the reference to the verified tag and
  advance the Unreleased baseline to that tag. Never create a tag for a link.
  Note any deferred tag/link verification in the handoff. For the first
  release, use its release or tag URL rather than inventing a baseline.
- Treat comparison links as complementary to the existing TOC anchors, not
  replacements. Include any link essential to understanding an entry directly
  inside the version section so extracted GitHub release notes still work.
- For draft-only or review requests, return the proposed Markdown instead of
  editing. Do not rewrite published release history unless explicitly asked.
- Release automation in `.github/workflows/release.yml` uses the exact-version
  extractor in `scripts/extract_release_notes.py`. Keep subsections at level
  three. For a versioned draft (including prereleases), run:

  ```bash
  python3 scripts/extract_release_notes.py --changelog CHANGELOG.md --version "$version"
  ```

  Check that the printed notes include the target's complete content and all
  essential upgrade instructions, not an adjacent version or prerelease.
  For a draft-only response, run against a scratch copy if possible. A missing,
  duplicate or empty target heading is a release-note extraction failure;
  do not fabricate content or work around it. Keep Unreleased-only drafts
  unversioned until a target section is intended.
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
- Review a first-time reader's path: can they tell what changed and who needs
  to act in under a minute? Check the summary and main bullets against the
  editorial targets; explain necessary longer bullets in the handoff.
- Canonical category headings are used consistently, empty headings omitted,
  deprecations and removals explicit, dates verified, comparison links grounded,
  and the versioning policy accurately described. No invented dates or tags.
- Only the intended section, format attribution (if needed), related comparison
  references and corresponding TOC entry changed; historical content and
  unrelated Unreleased entries remain intact. Inspect
  `git diff --check` and `git diff -- CHANGELOG.md` (or equivalent).
- Reconcile the selected candidate again if its revision changed during work.
- In the handoff, include the checked evidence for each major theme, any
  unresolved entries, and how the extraction/readability checks were exercised.
  For draft-only, clearly distinguish the proposed version section from entries
  that should remain under Unreleased.

Report the version, baseline and candidate SHAs, change summary, where the
draft lives, verification performed, and any missing evidence or release
decisions. Keep this evidence in the handoff, not as scratch notes in the
public changelog. The changelog is a communication artifact, not permission
to release or a substitute for the project's release gates.

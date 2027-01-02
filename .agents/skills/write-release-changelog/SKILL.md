---
name: write-release-changelog
description: "Write or revise the upcoming pg_trickle release changelog in plain, human-readable Markdown based on Keep a Changelog 1.1.0. Use when drafting release notes, summarising what's new since the last release, preparing CHANGELOG.md for a release, or simplifying technical changelog entries without losing upgrade, compatibility, or correctness information."
argument-hint: "Optional target version and release ref (e.g. 0.109.0 main); specify draft-only or finalise if needed."
---

# Write Release Changelog

Write for curious non-specialists, PostgreSQL users, database operators, and
application developers who want to know what changed, why it matters, and what
they need to do. Follow the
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

Research like an engineer; write like a technical communicator. Assume the
first-time reader knows what a database is but not PostgreSQL internals,
pg_trickle's architecture, or the history of the issue tracker. Use progressive
disclosure: the same release should work for a curious non-specialist, an
application developer or database operator, and a PostgreSQL expert.

### Layer 1 — The release at a glance

- Start with 2–3 short sentences (aim for 40–80 words). Explain the practical
  outcomes and why they matter, in order of user impact: what people can now
  do, what works better, or which risks have been addressed. Give enough context
  for someone unfamiliar with the project to understand the benefit.
- For a broad release, use 3–6 plain-language highlights only if the opening
  paragraph alone is not enough for a quick scan. Do not repeat the full
  category list. A small patch can use just a short introduction.
- Keep the overview free from unexplained acronyms, internal component names,
  issue/roadmap IDs, SQL syntax, and release-qualification jargon. Prefer a
  concrete scenario to an abstract claim (e.g. "when several reports depend on
  one another" instead of "fused graph maintenance").
- If readers must take action or existing results may be incorrect, add a
  prominent warning immediately after the introduction, referring to Upgrading.
  Flag material compatibility or safety restrictions in the visible notes;
  never leave them exclusively behind a details disclosure.

### Layer 2 — What changed and what to do

- Keep the canonical Added, Changed, Deprecated, Removed, Fixed and Security
  categories. Write for application developers and database operators, not
  just contributors. Start each bullet with a specific, benefit- or
  symptom-led phrase, followed by what changed, who is affected, and any
  relevant conditions. Use active voice and familiar words. Explain the
  purpose of a feature before naming its implementation.
- Give each bullet one user-facing idea in 1–2 sentences (aim for 15–45
  words). Group closely related fixes by outcome, not by commit, internal
  subsystem or roadmap work item. Split a long bullet when it covers
  distinct user outcomes; move mechanisms and exhaustive cases to Detailed
  changes. Treat these length targets as editorial heuristics, never reasons
  to drop a material limitation or action.
- Use plain equivalents wherever precision permits, for example "records of
  source changes" rather than "persistent CDC window", "rebuild from source
  data" rather than "protected FULL reinitialization" (retain the precise mode
  when required for action), and "refuses unsafe work" rather than "fails
  closed". Explain acronyms in context on first use, not just by spelling out
  their letters: CDC records database changes for refresh; do not assume the
  expansion "change data capture" alone explains why it matters. Keep exact
  SQL, settings, options, error and version identifiers in backticks where
  they help someone identify a case or act.
- Avoid vague headlines such as "Hardening", "Qualification", "Contract truth"
  or "Operational excellence". Describe an observable benefit without
  generalizing a narrow fix into a blanket correctness, performance, uptime
  or compatibility promise. Distinguish candidate recommendations from
  qualified support.
- Use Security for vulnerabilities and highlight breaking changes with
  **Breaking change:** in their appropriate category. Explicitly describe
  deprecations and removals, including replacements and migration steps when
  known. Keep affected versions, supported configurations, opt-in/experimental
  status, exclusions, defaults, and risk-bearing limitations visible.
- Upgrading is actionable, not a summary of implementation changes. State the
  supported predecessor, whether an upgrade alone repairs existing results,
  any backup/rollback constraints, and the required actions in execution
  order. For a complex upgrade, separate the common procedure from
  affected-user checks and repairs with clear labels. Do not hide required
  commands, safety conditions or affected-case lists behind a disclosure.
  Verify them against `docs/UPGRADING.md`, `docs/ROLLBACK_RUNBOOK.md`,
  installation docs and migration SQL; link to the relevant instructions.
  Never invent commands or promise automatic repair, zero downtime or
  compatibility without evidence.

### Layer 3 — Technical depth on demand

- Put exact mechanisms, algorithms, SQL edge cases, exhaustive compatibility
  details, issue/PR references and test/benchmark conditions in a clearly
  grouped Detailed changes section (prefer a collapsible HTML details block
  for large releases). Preserve the technical substance of existing verified
  entries when moving it; avoid duplicating the main bullets verbatim.
- Keep the detail useful to experts: include meaningful exact identifiers,
  searchable terminology and links, and distinguish implemented behavior,
  test evidence, measured results and qualification. Do not imply more than
  the evidence supports.
- Use repository-relative links in the changelog or verified absolute links
  that also work when extracted into GitHub release notes.

Illustrative rewrites (not claims about a particular release):

| Technical input | Visible release note | Technical detail to retain |
| --- | --- | --- |
| Restore planner GUCs at owner-context delta apply boundary. | **Less work refreshing dependent tables.** Eligible refreshes can use database indexes instead of doing unnecessary work. | Restore planner settings after applying changes; identify the eligible indexed probes. |
| Fix silent downstream divergence when jobs miss older buffered changes. Existing divergent tables require ordered rebuild. | **Prevent missed updates in connected stream tables.** Parallel refreshes now process changes left over from earlier jobs. Upgrading alone does not repair existing incorrect results. | Describe persistent change-buffer bounds, affected worker path and issue reference; retain verified ordered repair in Upgrading. |
| Metric-aware ANN index helpers and durable external maintenance requests. | **Keep AI search results up to date.** Applications using pgvector can more easily maintain search indexes as their data changes. | Approximate nearest-neighbor (ANN) helpers, distance metrics, durable external request semantics and actual limits. |
| Phase 1 adds an internal catalog and reaper; opt-in public API still unimplemented. | Describe verified cleanup behavior in Changed if it affects operators; omit the planned API from Added. | Explain persisted-state recovery and explicitly unavailable execution if relevant. |

Never infer a numerical speedup merely from the availability of an index.
Check that moving detail has not obscured who is affected or what action is
required.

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

Retain a brief benefit-led release introduction (and optional short highlights
and prominent action warning when warranted), plus `Upgrading` and
`Detailed changes` subsections when relevant as pg_trickle-specific extensions. They do not
replace the canonical categories. For example (placeholders only):

```markdown
## [X.Y.Z] - YYYY-MM-DD

<Plain-language paragraph explaining the release's benefits>

<Optional short highlights for a broad release and prominent action warning if needed>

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
- Review the three reading paths independently, hiding Detailed changes for
  the first two:
  - In about 30 seconds, can a non-specialist explain the main benefit and why
    it matters without looking up jargon?
  - In a few minutes, can a developer or operator identify whether they are
    affected, what behavior changed, the supported configurations, and
    precisely what actions are required before trusting or resuming results?
  - Can a technical reader locate the exact behavioral boundaries, supporting
    evidence, relevant identifiers and issue/PR references on demand?
  Rewrite if any answer is no. Read the introduction and bold bullet headings
  in isolation: they should communicate concrete user outcomes, not an
  internal work inventory. Scan the visible prose for unexplained acronyms and
  implementation jargon; retain exact terms needed for action, but move
  incidental ones deeper. Check the editorial targets and explain necessary
  longer bullets in the handoff.
- Compare the technical and operational facts before/after an editorial
  rewrite: no material facts, compatibility limits, references, caveats or
  required action should disappear or become weaker. When updating wording
  only, preserve the existing candidate scope and qualification status;
  explicitly identify a prose-only review as such, not a new release
  qualification.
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

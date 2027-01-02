# Development guidelines for pg_trickle

PostgreSQL 18 extension in Rust with pgrx 0.18.x, implementing stream tables
through differential view maintenance.

Optimize for low latency, high throughput, and scalability. Use differential
refresh wherever possible. Full refresh is a last resort. Never trade correctness
or durability of committed changes for performance. Data loss is unacceptable.

## Autonomy and task ownership

When implementation is requested, own the task end to end: investigate, plan
as needed, implement, validate, fix discovered problems, and complete authorized
delivery. Do not stop at a plan, diagnosis, partial implementation, or a
recommendation to perform work you can do yourself.

- A direct user request is sufficient implementation scope; an owning GitHub
  issue is not a prerequisite. Make reasonable, reversible decisions within
  that scope using the codebase, tests, and established conventions.
- Exercise autonomy over implementation decisions, not over the user's
  intent. Resolve routine uncertainties independently and fix related problems
  necessary for the requested outcome. Do not expand the authorized scope,
  weaken acceptance criteria, or take unrelated external actions; report
  unrelated findings instead.
- If a check, tool, or external dependency is unavailable, diagnose the
  limitation, use permitted equivalent tooling where available, and continue
  independent work. Ask for help only when meaningful progress genuinely
  requires missing information, permission, or a material decision outside
  the authorized scope.
- Respect user instructions, tool permissions, branch protections, accepted
  commitments, and all correctness, durability, security, compatibility, and
  qualification requirements. Autonomy is not permission to bypass them.
- **Trusted-base policy:** Evaluate changes to agent authorization, merge
  requirements, qualification criteria, test-evidence controls, or security
  policy against the trusted target-base revision, before applying any
  proposed policy. A candidate must never authorize its own delivery by
  weakening or replacing the rules governing it. Preserve the base policy's
  required assurance and obtain explicit owner authorization for reductions;
  passing a candidate's modified checks alone is not evidence of compliance.

## Workflow

- After any code change, run `just fmt`, then `just lint`. Both must pass with
  zero warnings. The [justfile](justfile) defines the checks and test recipes.
  If infrastructure prevents a check, follow the draft and qualification
  rules below rather than treating it as a pass.
- After SQL-facing changes, run the relevant tiers under [Testing](#testing).
- Verify repository, intended base, branch ownership, and working-tree or
  published-head state before editing, committing, or pushing. Reuse a
  task-owned branch or the head of the PR explicitly being updated. If on
  `main` or an unrelated branch, create a task-scoped branch from the intended
  base without overwriting, discarding, or incorporating unrelated work
  (use a separate worktree or the GitHub API when appropriate).
- **Autonomous Git delivery is the default for implementation.** A request
  to implement, fix, refactor, or otherwise change the repository authorizes
  and requires task-scoped commits, pushes to the task-owned branch, and
  creation or updates of its PR, followed by merge once qualified, even
  when the user does not mention Git, an issue, a PR, or a merge. Do not ask
  for separate approval or merely provide Git commands when you can execute
  these steps with permitted tooling.
- Stage only task-related changes, make meaningful commits, and publish the
  candidate according to the preflight rules below. Reuse the task's open
  PR instead of creating duplicates; update its description and evidence
  after additional commits and manage draft/ready status under the PR rules.
  Investigate relevant CI and review feedback, commit and push corrections,
  and update the same PR without additional approval within the task's scope.
- Exceptions: obey an explicit local-only, no-commit, no-push, no-PR,
  PR-only, no-merge, or review-before-merge instruction. Leave local-only changes
  uncommitted unless the user requests a local commit. Review-only and PR
  metadata-only requests do not authorize source changes, pushes, or merges.
  If no changes are needed, do not manufacture an empty commit or PR.
  Separate unrelated changes into separate commits when useful. Never write
  directly to `main`, force-push, or publish a release without explicit
  authorization. Merge only task-owned PRs or other PRs within an explicitly
  authorized task, not unrelated PRs.

### Delivery, coordination, and evidence

- **Reconcile before editing:** Proportion discovery to the scope and risk.
  Before modifying coupled code or resuming in-flight work, inspect the
  owning GitHub issue (if one exists), relevant open PRs (`gh pr list` or
  equivalent), and current base/branch state against actual code and checks.
  Fetch the intended base, inspect relevant PR diffs and acceptance criteria
  for semantic overlap (not only shared files), and account for truncated PR
  listings. Do not require exhaustive PR review for isolated changes. Keep
  handoff state (current revision, completed/unexecuted checks, blockers,
  next action) in the owning issue or PR when available, otherwise in the
  final response rather than ad-hoc root handoff files.
- **Preserve commitments:** You may adapt internal implementation strategy
  within the authorized task, but do not change accepted behavior, defaults
  (such as `pg_trickle.full_refresh_strategy`), compatibility/upgrade
  guarantees, failure/recovery semantics, resource bounds, or required
  assurance without explicit owner authorization.
- **Report truthful, revision-bound evidence:** Record exact commands, observed
  counts and outcomes (passed, failed, skipped, pending, not run, or not
  applicable, with reasons), examined head/base SHAs, and working-tree changes
  if any. For installed-extension checks, record the package/image identity
  and how it was bound to the tested source; use the existing candidate
  provenance checks where applicable. Distinguish static inspection,
  synthetic-buffer component tests (`just test-dvm`), and installed-extension
  E2E/CI results; do not represent self-review as independent review, and
  revalidate affected checks after head or base changes.

### Pull requests

Use a draft-first, local-preflight workflow for iterative autonomous delivery:

- Open iterative work as a draft PR (`gh pr create --draft` or equivalent).
  When triggered, hosted CI provides fast feedback
  (`release-qualification-contract`, plus `unit-tests` for runtime/harness
  changes) without queuing ready-only E2E, `pgvector`, `S1`, `shipping`, or
  `windows` jobs. When the mandatory queue is verified, ordinary PRs defer
  integration and expensive qualification to the exact merge group; its
  routine tier is limited to the documented allowlist. The additional
  subsystem selector defaults to observation. Only use targeted coverage
  under the nightly-health and rollout rules in docs/CI_COVERAGE.md. Scheduled/manual CI and
  exact release qualification retain broader checks. Without a verified queue,
  draft and ready PRs retain the previous full selected coverage. Policy-changing
  PRs retain the previous coverage regardless of queue availability. Check actual
  workflow triggers as well as path classification: for example,
  [ci.yml](.github/workflows/ci.yml) triggers on all PRs (keeping
  `push.paths-ignore` for `AGENTS.md`-only and certain OpenWiki-only diffs),
  whereas [lint.yml](.github/workflows/lint.yml) and
  [docs-drift.yml](.github/workflows/docs-drift.yml) use positive `paths:`
  filters. An absent or skipped workflow is not passing evidence.
  For required checks that will not run automatically, obtain permitted
  equivalent current-candidate evidence or record the blocker and seek an
  owner decision; do not add unrelated files just to trigger CI.
- Start with focused checks and expand to all applicable local preflight:
  `just fmt`, `just lint` (including `agent-metadata-check`), and
  `python3 -m unittest discover -s scripts -p 'test_*.py'`. For runtime or
  harness changes, also run `just test-unit` and every applicable test layer
  under [Testing](#testing). For exclusively non-runtime changes classified
  as such by [.github/ci-paths.yml](.github/ci-paths.yml), omit only inapplicable
  runtime checks and explain why; retain relevant static and contract checks.
- Normally complete local preflight before pushing or marking ready. When
  required local checks are blocked by infrastructure, diagnose and record the
  limitation, complete all available checks, and use an authorized draft push
  to obtain equivalent hosted evidence or preserve reviewable work. A draft
  push is not a qualification verdict. Do not weaken assertions, omit required
  layers, or describe unexecuted checks as passed.
- Mark the PR ready (`gh pr ready`) once the candidate is coherent, available
  local preflight passes, and no known candidate failure is unresolved. For
  each infrastructure-blocked local check, require equivalent passing hosted
  evidence on the current candidate: identify the actual workflow/job/step
  and proof layer rather than relying on a green aggregate status. If it is
  triggered by the candidate but runs only on ready PRs, record it as pending
  and mark ready to obtain that evidence. For explicitly deferred proof layers,
  record them as pending merge-group qualification and do not claim they
  passed on the PR. Otherwise keep the PR in draft until equivalent evidence
  or an owner decision is available. Preserve full current-SHA hosted qualification (`PR correctness`,
  `pgvector compatibility verdict`, and applicable companion workflows) and
  all required evidence before merge.
- Never suppress, hide, or blindly auto-retry first-attempt failures. Preserve
  the original evidence, investigate and fix the underlying cause, then
  revalidate the corrected revision. Unchanged-revision infrastructure retries
  remain an explicit operator decision. Do not mandate batching unrelated
  changes into one PR, and do not bypass ready validation for urgent fixes
  when an immediate ready PR is appropriate. Keep superseded-run
  auto-cancellation and immutable report/artifact evidence retention intact.
- Monitor current-SHA CI and review feedback while progress is possible.
  Investigate failures and deliver corrective revisions autonomously. A
  pending check is not a reason to ask a human to take over. If session or
  infrastructure limits prevent continued monitoring, leave a revision-bound
  handoff with outstanding checks and next action; do not claim qualification
  or merge readiness.

For PR creation or description updates, use a fresh UTF-8 body and verify
the published text. Prefer a unique temporary body file with
`gh pr create --title "..." --body-file <file>` or
`gh pr edit <number> --body-file <file>`; write it with an available reliable
file-writing tool (not shell heredocs or echo) and read it back before
submitting. An equivalent GitHub
API/connector that submits the complete body is also acceptable. Verify
line breaks, Unicode, and the absence of stale or garbled content using
`gh pr view <number> --json body --jq '.body'` or equivalent.

### Autonomous merge

Merge the task's PR as the normal final delivery step, without waiting for
a separate human confirmation, unless the user opted out. Before merging:

1. Verify the exact repository, intended base, current PR head, task ownership
   and scope. Reconcile intervening base/head changes, conflicts, and relevant
   overlapping work; revalidate affected evidence. Do not overwrite history.
2. Verify all applicable local or permitted equivalent qualification and
   current-SHA hosted checks, including `PR correctness`,
   `pgvector compatibility verdict`, and applicable companion workflows.
   Inspect actual required checks and proof layers; a green aggregate,
   missing workflow, skipped required check, or stale result is insufficient.
3. Resolve blocking review findings, satisfy all required independent reviews
   and branch protection/ruleset requirements, and verify the PR is mergeable.
   Obtain permitted independent agent review when it satisfies project and
   platform requirements; never count author self-review as independent.
   Do not invent an extra human sign-off when no human approval is required.
   Never dismiss blocking reviews, bypass protections, weaken checks, or use
   administrative overrides to enable a merge.
4. Bind qualification to the examined head and target-base revisions. Prefer
   an enforced merge queue that qualifies the integrated candidate, or strict
   up-to-date-base required checks. A head-SHA guard alone does not prevent a
   concurrent base change. If the base advances, reconcile and revalidate
   affected proof layers before merging. Without server-enforced base freshness,
   use serialized merge coordination for changes whose assurance depends on
   the integrated base; otherwise record the blocker. For demonstrably
   independent changes, document why intervening base changes do not affect
   qualification and recheck both revisions and applicable gates immediately
   before merging; this fallback is not atomic.
5. When qualified, merge using the repository's permitted merge method or
   required merge queue, guarding against an unexpected head revision (for
   example, `gh pr merge <number> --match-head-commit <verified-sha>` with the
   appropriate merge method, or the equivalent API). Do not enqueue or enable
   unattended merge while any required assurance is outstanding unless the
   queue/automation enforces every outstanding gate. Verify the final merged
   state and resulting base revision; monitor applicable post-merge checks
   within the task's scope.

Only involve a human when truly required by access controls, mandatory human
review, a material decision outside the authorized scope, or an otherwise
unresolvable blocker. If merge is blocked, continue all independent work and
leave the exact reason and next action on the PR. Never treat the absence of a
configured required status check as permission to skip a project requirement.
Prefer mechanically enforced status checks and merge protections over
instruction-only gates; track enforcement gaps separately, and do not change
rulesets or protections without explicit owner authorization.
The `Protect main` ruleset requires `PR correctness` and
`pgvector compatibility verdict`, and an enforced merge queue qualifies the
actual integrated candidate. A green deferred PR verdict is validation, not
complete integration evidence. Before enqueueing, verify that the queue is
mandatory and enforces the applicable integrated-candidate tier, and that all other
applicable companion gates have passed on the required candidate. Preserve
the full strict-base PR fallback if queue enforcement is unavailable; before
disabling the queue, restore full PR qualification and revalidate deferred PRs.
See [docs/CI_COVERAGE.md](docs/CI_COVERAGE.md) (Issue #1707).

### Definition of done

Track these distinct states against the actual candidate and authorized scope:

- **Implementation complete:** Requested behavior, applicable regression
  coverage, and documentation are in place; known introduced defects are resolved.
- **Validation complete:** All applicable checks for the requested outcome have
  passed on the identified candidate, including any required equivalent evidence.
- **Delivered:** Task changes are committed and pushed to the task-owned
  branch, and the corresponding PR is created or updated with current
  evidence (unless the user explicitly requested a different delivery mode).
  Verify the remote head and PR; do not substitute suggested commands for
  delivery. Delivery is not proof of validation or readiness to merge.
- **Merge-ready:** All applicable current-SHA qualification, review, and
  repository merge requirements are satisfied. Proceed to merge autonomously
  unless the user opted out.
- **Merged:** The PR is confirmed merged into the intended base; record the
  resulting revision and applicable post-merge check status.

An implementation task is complete only when implementation, required
validation, authorized delivery, and the default merge are complete (or
the user explicitly requested a different delivery mode). If a genuine
blocker prevents completion after reasonable attempts, report the exact
blocker, achieved states, outstanding checks or decisions, and next action.
Distinguish an incomplete handoff from a completed task. Do not treat an
outstanding merge gate as a reason to abandon work that can still be
completed independently.

## Coding conventions

### Errors and SQL boundaries

- Define errors as `PgTrickleError` variants in [src/error.rs](src/error.rs).
  Propagate `Result<T, PgTrickleError>` and convert at the API boundary with
  `pgrx::error!()` or `ereport!()`.
- Keep `unwrap()` and `panic!()` out of non-test code, including SQL-reachable code.
- Include context in errors, such as the table name or query fragment.
- Annotate SQL functions with `#[pg_extern(schema = "pgtrickle")]`.
- Keep catalog tables in `pgtrickle` and change buffers in `pgtrickle_changes`.
- Use pgrx logging macros such as `pgrx::log!()`, `info!()`, `warning!()`, and
  `error!()`. Do not use `println!()` or `eprintln!()`.

### SPI

- Access catalogs through `Spi::connect()`. Keep connections short-lived and
  move long operations outside SPI blocks.
- Cast PostgreSQL `name` columns to `text` before fetching Rust `String` values,
  for example `n.nspname::text`. `name` has OID 19; pgrx expects `text`, OID 25.
- Return `Option` for missing catalog objects. CTEs, subquery aliases, and
  function-call ranges need not exist in `pg_class`. Avoid `.first().get()` on
  possibly empty results.
- Separate pure decision logic from SPI calls for unit testing without a
  backend. See `classify_relkind` and `strip_view_definition_suffix` for examples.

### Memory, workers, and configuration

- Minimize `unsafe` and wrap `pg_sys::*` calls in safe abstractions. Every
  `unsafe` block needs a `// SAFETY:` comment.
- Be explicit about PostgreSQL memory contexts. Use `PgLwLock` or `PgAtomic`
  for shared state and initialize it with `pg_shmem_init!()`.
- Register workers with `BackgroundWorkerBuilder`. Check `pg_trickle.enabled`
  before doing work and handle `SIGTERM` gracefully.
- Document GUCs and choose sensible defaults. Every
  `pub static PGS_*: GucSetting<...>` needs a `///` doc comment so
  `gen_catalogs.py` includes it in [docs/GUC_CATALOG.md](docs/GUC_CATALOG.md).

## Testing

Use the relevant recipe from the [justfile](justfile):

| Scope | Command | Infrastructure |
|-------|---------|----------------|
| Pure Rust unit tests in `src/` | `just test-unit` | No database |
| DVM component execution tests (synthetic buffers; does not load extension/triggers/workers) | `just test-dvm` | Testcontainers |
| Integration tests in `tests/` | `just test-integration` | Testcontainers |
| Eligible E2E tests | `just test-light-e2e` | Packaged extension mounted into stock PostgreSQL |
| Targeted full E2E binary (zero retries, nextest) | `scripts/run_e2e_tests.sh --test <target> --retries 0 --no-fail-fast` | Docker E2E image (build/verify first) |
| Full E2E tests | `just test-e2e` | Rebuilds the custom Docker image |
| DVM oracle negative controls | `just dvm-negative-controls` | Rebuilds the custom Docker image |
| Unit, integration, full E2E, and pgrx tests | `just test-all` | Docker and pgrx |
| Ignored TPC-H tests | `just test-tpch` | Rebuilds the custom Docker image |
| dbt integration | `just test-dbt` | Docker and dbt |

- Read the relevant sections of [docs/CI_COVERAGE.md](docs/CI_COVERAGE.md) to
  select every applicable layer for the changed behavior and risk. Passing a
  component or light-E2E test does not replace required installed-extension or
  full-harness qualification. Every new `tests/e2e_*.rs`
  target must be allocated in [.github/ci-suites.json](.github/ci-suites.json)
  or [scripts/run_light_e2e_tests.sh](scripts/run_light_e2e_tests.sh) and pass
  `python3 scripts/ci_pr_suite.py --list` before CI will accept it.
- Use Testcontainers for integration and E2E tests, never a local PostgreSQL
  instance. Use `#[tokio::test]`, name tests
  `test_<component>_<scenario>_<expected>`, and cover success and failure paths.
- Reuse [tests/common/mod.rs](tests/common/mod.rs). The custom image is defined
  in [tests/Dockerfile.e2e](tests/Dockerfile.e2e).
- Check [scripts/run_light_e2e_tests.sh](scripts/run_light_e2e_tests.sh) for light
  E2E eligibility. It packages the extension with `cargo pgrx package`.
- Rebuild stale E2E images with `just build-e2e-image` before using any
  runner that skips the build, including the targeted full E2E runner.
  Verify the image matches the candidate before reuse; record the
  image/package identity and use
  [candidate provenance checks](scripts/candidate_provenance.py) where
  applicable. `just test-dbt-fast` skips the dbt image rebuild.
- `just test-all` excludes ignored TPC-H tests. Use `TPCH_CYCLES` to control the
  TPC-H mutation cycle count, for example `TPCH_CYCLES=5 just test-tpch`.
- Before merging DVM, refresh, or CDC changes, a manual CI run is recommended:
  `gh workflow run ci.yml --ref <branch-name>`. Check
  [.github/workflows/](.github/workflows/) for current triggers and coverage.
  TPC-H nightly, benchmarks, and stability tests also have separate workflows.

## Task-specific references

- For architecture and module responsibilities, read
  [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and inspect [src/](src/).
- For SQL API changes, read [docs/SQL_REFERENCE.md](docs/SQL_REFERENCE.md).
- For GUC changes, read [docs/CONFIGURATION.md](docs/CONFIGURATION.md).
- For build prerequisites, read [INSTALL.md](INSTALL.md).
- For CDC changes, read [src/cdc/mod.rs](src/cdc/mod.rs),
  [src/config/cdc.rs](src/config/cdc.rs), and the decisions in
  [plans/adrs/PLAN_ADRS.md](plans/adrs/PLAN_ADRS.md). Default CDC uses
  statement-level AFTER triggers to capture changes into
  `pgtrickle_changes.changes_<oid>` in the source transaction. Preserve that
  atomicity when changing trigger-based capture.
- For design plans and document naming conventions, read
  [plans/PLAN.md](plans/PLAN.md) and [plans/README.md](plans/README.md).
- For test-tier proof boundaries and PR CI allocation, read
  [docs/CI_COVERAGE.md](docs/CI_COVERAGE.md).
- For DVM oracle negative controls, read
  [tests/corpus/dvm_negative_controls/README.md](tests/corpus/dvm_negative_controls/README.md).
- For S1 qualification, merge-vs-release floors, and exact-revision paired
  comparisons, read [benchmarks/s1/README.md](benchmarks/s1/README.md).
- For dbt work, follow [dbt-pgtrickle/AGENTS.md](dbt-pgtrickle/AGENTS.md).

## Agent skills

Keep project-wide skills under `.agents/skills/<skill-name>/SKILL.md` for
shared agent discovery. Do not duplicate a skill in `.github/skills/`.

### Release changelog

Use the [write-release-changelog skill](.agents/skills/write-release-changelog/SKILL.md)
to prepare or revise upcoming release notes in plain language.

### Issue tracker

Issues and specs live in GitHub Issues; use `gh` or an equivalent permitted
GitHub integration for operations. See `docs/agents/issue-tracker.md`.

### Triage labels

Use the five default triage labels. See `docs/agents/triage-labels.md`.

### Domain docs

Use the single-context layout. See `docs/agents/domain.md`.

### Repository wiki

Use the project OpenWiki skill and MCP server for requested wiki generation or
maintenance. See `docs/agents/openwiki.md` and `openwiki/INSTRUCTIONS.md`.

<!-- OPENWIKI:START -->

## OpenWiki

This repository has a generated `openwiki/` evidence index. It is optional just-in-time context, not required startup reading.

- Do not enumerate, preload, or search wikis at task start. Use retrieval when the user asks for it, when unfamiliar architecture or dependency behavior materially affects the task, or when source inspection leaves an important uncertainty. Stop once the question is grounded.
- When those conditions apply and OpenWiki retrieval tools are available, use `openwiki_search` for just-in-time context and `openwiki_read` for the relevant complete sections. If search returns `workspace_required`, ask which listed workspace to use and retry with its ID.
- Use `openwiki_list_workspaces` or `openwiki_list_wikis` when workspace membership itself needs to be discovered.
- If the retrieval tools are unavailable, read `openwiki/quickstart.md` and follow its links to the relevant pages.
- Treat source code and tests as authoritative. A brief's unknowns and review items are verification gaps, not automatic requirements.
- Prefer the narrowest quiet validation that proves the changed behavior. Preserve complete failure output.

Do not hand-edit generated OpenWiki pages unless explicitly asked; prefer updating source code/docs and letting OpenWiki regenerate.

<!-- OPENWIKI:END -->

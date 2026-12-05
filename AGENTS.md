# Development guidelines for pg_trickle

PostgreSQL 18 extension in Rust with pgrx 0.18.x, implementing stream tables
through differential view maintenance.

Optimize for low latency, high throughput, and scalability. Use differential
refresh wherever possible. Full refresh is a last resort. Never trade correctness
or durability of committed changes for performance. Data loss is unacceptable.

## Workflow

- After any code change, run `just fmt`, then `just lint`. Both must pass with
  zero warnings. The [justfile](justfile) defines the checks and test recipes.
- After SQL-facing changes, run the relevant tiers under [Testing](#testing).
- Create a new branch only when the current branch is `main`.
- Commit only with explicit user authorization. When you edit files, include
  staging and commit commands in the final response, with a message summarizing
  the changes. Separate unrelated changes into separate commits when useful.

### Pull requests

For PR creation or description updates:

1. Remove any stale temporary body file, for example `rm -f /tmp/pr_TICKETNAME.md`.
2. Write the UTF-8 description with the `create_file` tool. Do not use shell
   heredocs or `echo` to write PR bodies, to avoid corrupted or stale content.
3. Read the file back. Verify line breaks, Unicode, and the absence of garbled
   content before using it.
4. Pass the file to `gh pr create --title "..." --body-file /tmp/pr_TICKETNAME.md`
   or `gh pr edit <number> --body-file /tmp/pr_TICKETNAME.md`.
5. Verify the published body with `gh pr view <number> --json body --jq '.body'`.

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
| Integration tests in `tests/` | `just test-integration` | Testcontainers |
| Eligible E2E tests | `just test-light-e2e` | Packaged extension mounted into stock PostgreSQL |
| Full E2E tests | `just test-e2e` | Rebuilds the custom Docker image |
| Unit, integration, full E2E, and pgrx tests | `just test-all` | Docker and pgrx |
| Ignored TPC-H tests | `just test-tpch` | Rebuilds the custom Docker image |
| dbt integration | `just test-dbt` | Docker and dbt |

- Use Testcontainers for integration and E2E tests, never a local PostgreSQL
  instance. Use `#[tokio::test]`, name tests
  `test_<component>_<scenario>_<expected>`, and cover success and failure paths.
- Reuse [tests/common/mod.rs](tests/common/mod.rs). The custom image is defined
  in [tests/Dockerfile.e2e](tests/Dockerfile.e2e).
- Check [scripts/run_light_e2e_tests.sh](scripts/run_light_e2e_tests.sh) for light
  E2E eligibility. It packages the extension with `cargo pgrx package`.
- Rebuild stale E2E images with `just build-e2e-image` before using a runner that
  skips the build. `just test-dbt-fast` skips the dbt image rebuild.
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
- For design plans, read [plans/PLAN.md](plans/PLAN.md).
- For dbt work, follow [dbt-pgtrickle/AGENTS.md](dbt-pgtrickle/AGENTS.md).

## Adaptive engineering

Apply the installed [AASE skills](https://github.com/grove/adaptive-agentic-software-engineering/tree/c2f2d20a995140c32b9b4090cb93e5b7f7a3ef45/skills)
within this project's existing policies and authorized scope.

- `aase-deliver`: own and execute the authorized outcome.
- `aase-reassess`: investigate a material challenge to the implementation strategy.
- `aase-review`: independently challenge correctness and evidence.
- `aase-resume`: recover and continue interrupted work.
- `aase-assess`: identify constraints on reliable, efficient delivery.

### Own the authorized capability

For substantial work, prefer one complete capability or milestone as the unit
of delegation. The primary agent owns its trajectory, coordination, verification
and delivery. Ordinary known fixes remain focused tasks. Establish the outcome,
acceptance, scope, budget and delegated endpoint in the existing owning issue or
plan. Use one logical capability-level Goal where the client supports it;
otherwise retain the objective in the existing work record.

Explicit user authorization may cover the commits and PRs needed for the whole
objective, consistent with the workflow and contributor policy. Merge only when
separately and explicitly delegated (including as part of the initial objective),
after independent review and all applicable checks cover the actual candidate
and current integration base. Reconcile and revalidate affected evidence when
either changes. Do not write directly to main or self-approve. Adapt internal
strategy, not the accepted envelope: changes to accepted behavior (including
availability and concurrency), compatibility, failure/recovery semantics,
resource limits, required assurance or the approved delivery budget need explicit
authorization from the responsible owner before affected work proceeds, even
within the same named capability. New scope, policy changes, privileged actions
and releases remain separately authorized. Continue unaffected work within
existing authority. Installing skills or launching a Goal grants no permissions.

Continue after each issue, PR or runnable increment while defensible authorized
work remains. Reconcile actual main, open PRs, outstanding acceptance and active
ownership; select the next ready action. Delegate only independently ready work
that benefits the critical path, in isolated branches or worktrees with one owner
per coupled change. Use existing issue/PR records for material decisions, actual
evidence, assignments, blockers and the next action. Use `aase-resume` to reconcile
actual ownership. Confirm one authoritative owner and that conflicting execution
has stopped, relinquished scope or is enforceably excluded before overlapping
mutations or integration. Use enforced atomic claims/transfers where available;
otherwise have the authorized coordinator or maintainer resolve contested claims.
An issue assignment, comment or expired session alone is not a lock. Hold only
contested work until resolved; recheck ownership before shared changes and merge.
If review or CI is pending, advance unaffected work; otherwise record the
resumption condition.
Stop on completion, interruption, budget exhaustion or a genuine blocker.
Do not assume automatic background execution or resumption.

### Reassess and verify independently

Adapt the plan, not the product contract. Reassess when repeated special cases,
duplicated refresh/CDC mechanisms, failed composition, resource regressions or
stalled delivery challenge the approach, even if local tests pass. Fix known
defects directly. For unresolved structural questions, obtain independent
findings before choosing a strategy; compare retaining, consolidating and a
narrow alternative using the existing `aase-reassess` procedure. Reuse proven
mechanisms and keep investigations bounded.

Where supported, use the Codex specialists
[pg_trickle_architect](.codex/agents/pg_trickle_architect.toml) for structural
investigation and [pg_trickle_verifier](.codex/agents/pg_trickle_verifier.toml)
for separate-context correctness and evidence review. Scale independent review
to contract impact, especially DVM semantics, CDC, concurrency, recovery, SQL
security, upgrades, and changes to verification or operating policy. An ordinary
fix does not require two specialists. Use the `aase-review` minimum evidence
handoff in the existing issue/PR: acceptance contract, exact candidate/base,
actual diff and affected paths, risks, executed checks and evidence locations,
independent expectation basis, review scope and budget. The reviewer derives
expectations before relying on the author's explanation where practical. Use
actual independent findings, not a self-review or simulated delegate.
Specialists do not edit shared work, integrate or recursively delegate. Check
effective client permissions; role text is not a sandbox. Before relying on
these newly configured specialists for required independent assurance, follow
the [AASE operational check](https://github.com/grove/adaptive-agentic-software-engineering/blob/c2f2d20a995140c32b9b4090cb93e5b7f7a3ef45/agents/README.md#independence-and-permissions)
in the actual client: verify discovery, separate-context execution, skill access,
read-only shared-work boundaries and attributable findings on a pinned revision.
Use an isolated counterexample where practical. Until demonstrated, use an
independently qualified reviewer instead. Missing required assurance blocks
affected integration, not unrelated ready work.

Optimize independently verified outcomes per total engineering effort, not agent
activity or PR count. Reuse existing plans, issues, PRs, tests and tooling; record
material rework, costs and human interventions when observable. For initial use,
record an available comparable baseline and an acceptance-preserving retain,
narrow or reject criterion before execution; see the [AASE adoption guide](https://github.com/grove/adaptive-agentic-software-engineering/blob/c2f2d20a995140c32b9b4090cb93e5b7f7a3ef45/adoption/README.md#evaluate-the-adoption).
Preserve correctness, durability, availability, required checks and honest
evidence. Do not add standing roles, trackers or reports without a demonstrated
need.

## Agent skills

### Issue tracker

Issues and specs live in GitHub Issues; use `gh` for operations. See `docs/agents/issue-tracker.md`.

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

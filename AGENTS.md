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

### Delivery, coordination, and evidence

- **Reconcile before editing:** Before modifying coupled code or resuming
  in-flight work, inspect the owning GitHub issue, open PRs (`gh pr list`), and
  current base/branch state against actual code and checks. Fetch the intended
  base, inspect relevant PR diffs and acceptance criteria for semantic overlap
  (not only shared files), and account for truncated PR listings. Keep handoff
  state (current revision, completed/unexecuted checks, blockers, next action)
  in the owning issue or PR rather than creating ad-hoc root handoff files.
- **Preserve commitments:** You may adapt internal implementation strategy
  within an authorized issue, but do not change accepted behavior, defaults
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

- Open iterative work as a draft PR (`gh pr create --draft`) so hosted CI runs
  fast feedback (`release-qualification-contract`, plus `unit-tests` and
  `integration-tests` when runtime/harness paths change) without queuing
  ready-only E2E, `pgvector`, `S1`, `shipping`, or `windows` jobs.
- Run local preflight checks before pushing or marking ready: `just fmt`,
  `just lint` (including `agent-metadata-check`), and
  `python3 -m unittest discover -s scripts -p 'test_*.py'`. For runtime or
  harness changes, also run `just test-unit` and every applicable test layer
  under [Testing](#testing). For exclusively non-runtime changes classified
  as such by [.github/ci-paths.yml](.github/ci-paths.yml), omit only inapplicable
  runtime checks and explain why; retain relevant static and contract checks.
- Mark the PR ready (`gh pr ready`) once the candidate is coherent and local
  preflight passes, preserving full current-SHA hosted qualification (`PR correctness`,
  `pgvector compatibility verdict`, and applicable companion workflows) before merge.
- Never suppress, hide, or auto-retry first-attempt failures. Do not mandate
  batching unrelated changes into one PR, and do not bypass ready validation for
  urgent fixes when an immediate ready PR is appropriate. Keep superseded-run
  auto-cancellation and immutable report/artifact evidence retention intact.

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
| DVM component execution tests (synthetic buffers; does not load extension/triggers/workers) | `just test-dvm` | Testcontainers |
| Integration tests in `tests/` | `just test-integration` | Testcontainers |
| Eligible E2E tests | `just test-light-e2e` | Packaged extension mounted into stock PostgreSQL |
| Targeted full E2E binary (zero retries, nextest) | `scripts/run_e2e_tests.sh --test <target> --retries 0 --no-fail-fast` | Docker E2E image (build/verify first) |
| Full E2E tests | `just test-e2e` | Rebuilds the custom Docker image |
| DVM oracle negative controls | `just dvm-negative-controls` | Rebuilds the custom Docker image |
| Unit, integration, full E2E, and pgrx tests | `just test-all` | Docker and pgrx |
| Ignored TPC-H tests | `just test-tpch` | Rebuilds the custom Docker image |
| dbt integration | `just test-dbt` | Docker and dbt |

- Read [docs/CI_COVERAGE.md](docs/CI_COVERAGE.md) to select every applicable
  layer for the changed behavior and risk. Passing a component or light-E2E
  test does not replace required installed-extension or full-harness
  qualification. Every new `tests/e2e_*.rs`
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

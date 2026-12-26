# pg_trickle roadmap

This page tracks current release work and longer-term direction. See
[CHANGELOG.md](CHANGELOG.md) for shipped releases and the linked release plans
for details.

## Current work

[v0.111.0](https://github.com/trickle-labs/pg-trickle/releases/tag/v0.111.0)
was published on 2026-12-25. See the [release plan](plans/PLAN_0_111_0.md)
and [qualification record](https://github.com/trickle-labs/pg-trickle/issues/1805#issuecomment-8049315715)
for the distinct runtime and tag revisions.

Near-term priorities are production correctness and reliability, release
recovery and reproducibility, first-class TimescaleDB compatibility, production
longevity testing toward v1.0, and adoption through operational documentation
and ecosystem integration.

[v0.110.0](https://github.com/trickle-labs/pg-trickle/releases/tag/v0.110.0)
was published on 2026-12-21. Its release reconciliation, artifact checksums,
provenance and qualification record are in [tracker #1755](https://github.com/trickle-labs/pg-trickle/issues/1755#issuecomment-7929699025).

<details>
<summary>Completed releases through v0.110.0</summary>

| Version | Focus | Status |
|---------|-------|--------|
| [v0.106.0](roadmap/v0.106.0.md) | Verify package support, pending-data upgrades, platform tiers, and database resource budgets with executed evidence. | Released |
| [v0.107.0](roadmap/v0.107.0.md) | Back support claims and operator procedures with runtime tests. | Released |
| [v0.108.0](roadmap/v0.108.0.md) | Qualify incremental graph and consumer recovery. | Released |
| [v0.109.0](CHANGELOG.md#01090--more-dependable-live-data) | Improve CDC and differential refresh correctness. Qualify pgvector corpus maintenance, opt-in partition retention and published-package upgrades. | Released |
| [v0.110.0](CHANGELOG.md#01100--lower-cost-refreshes-and-stronger-release-assurance) | Reduce polling snapshot writes and window partition matching work; strengthen release evidence; repair reported upgrade and refresh regressions. | Released |

</details>

## Next planned release

[v0.112.0](plans/PLAN_0_112_0.md) targets first-class TimescaleDB hypertable
**source** compatibility ([#1659](https://github.com/trickle-labs/pg-trickle/issues/1659)):
real-extension multi-version qualification, chunk lifecycle and capture reconciliation,
time-series functions, protected TRIM/RETAIN, and the operational contract.
[Test infrastructure](https://github.com/trickle-labs/pg-trickle/pull/1849) has merged.
[Broader qualification](https://github.com/trickle-labs/pg-trickle/issues/1664) remains open.
Current support stays limited to the qualified configuration.

## Release constraints

- Preserve committed changes and transaction durability.
- Use differential refresh wherever supported. Keep whole-query `FULL` as a visible fallback of last resort.
- Keep `pg_trickle.full_refresh_strategy = 'locked'` and Shadow FULL execution
  contained. Preserve the SQL surface and v0.106.1 upgrade floor.

## Indefinitely deferred

[Availability-preserving FULL](https://github.com/trickle-labs/pg-trickle/issues/1519),
compatible semantic deployments and dependent dbt capabilities have no
release date or target version. Neither ordinary releases nor v1.0 require
them. Locked FULL remains the supported fallback. Family A2, rolling ranges
on a logged heap with independently advancing generations, remains the
preferred unqualified research direction. The [research handoff](plans/performance/REPORT_FULL_REFRESH_PROGRAMME_SUSPENSION.md)
preserves all safety and qualification gates and the conditions for resumption.

## v1.0 status

There is no v1.0 target date. Qualification, the 72-hour mixed-workload soak,
the longevity environment, and the release-candidate series remain deferred.
The [v1.0 plan](roadmap/v1.0.0.md-full.md) defines the stability contract,
including correctness, upgrade safety, stable public interfaces, and qualified
packages.

## Beyond v1.0

These plans are not v1.0 requirements. See each release plan for scope.

| Version | Direction | Status |
|---------|-----------|--------|
| [v1.1.0](roadmap/v1.1.0.md-full.md) | PostgreSQL 17 support, `SEARCH` and `CYCLE`, and an `auto_explain` hook. | Planned |
| [v1.2.0](roadmap/v1.2.0.md-full.md) | PGlite proof of concept and pg_partman integration. | Planned |
| [v1.3.0](roadmap/v1.3.0.md-full.md) | Extract `pg_trickle_core`. | Planned |
| [v1.4.0](roadmap/v1.4.0.md-full.md) | PGlite WASM extension. | Planned |
| [v1.5.0](roadmap/v1.5.0.md-full.md) | Reactive PGlite integration. | Planned |
| [v1.6.0](roadmap/v1.6.0.md-full.md) | Opt-in query acceleration using sufficiently fresh stream tables. | Planned |
| [v1.7.0](roadmap/v1.7.0.md-full.md) | Optional external workers and CDC consumers. | Optional |
| [v1.8.0](roadmap/v1.8.0.md-full.md) | Optional distributed computation and Kubernetes operator. | Optional |
| [v1.9.0](roadmap/v1.9.0.md-full.md) | Speculative federation and object-storage state, only if users ask for it. | Conditional |

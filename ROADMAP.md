# pg_trickle roadmap

This page tracks current release work and longer-term direction. See
[CHANGELOG.md](CHANGELOG.md) for shipped releases and the linked release plans
for details.

## Current work

[v0.110.0](plans/PLAN_0_110_0.md) is frozen for release qualification under
[tracker #1755](https://github.com/trickle-labs/pg-trickle/issues/1755). Its
four committed workstreams cover polling snapshot write amplification,
differential window partition matching, integrated-candidate merge
qualification and durable external qualification evidence, plus three final
user-reported regression fixes: native PostgreSQL error transparency (#1761),
IMMEDIATE nested join maintenance inside `UNION ALL` (#1762), and legacy
covering-index upgrade repair (#1763). Deferred scheduler,
broader pgvector, Shadow FULL, expanded TimescaleDB, companion integration and
PostgreSQL 19 work are outside this release.

[v0.109.0](https://github.com/trickle-labs/pg-trickle/releases/tag/v0.109.0)
is the latest published release. See the [release record](https://github.com/trickle-labs/pg-trickle/issues/1668)
for qualification and distribution evidence.

<details>
<summary>Completed releases through v0.109.0</summary>

| Version | Focus | Status |
|---------|-------|--------|
| [v0.106.0](roadmap/v0.106.0.md) | Verify package support, pending-data upgrades, platform tiers, and database resource budgets with executed evidence. | Released |
| [v0.107.0](roadmap/v0.107.0.md) | Back support claims and operator procedures with runtime tests. | Released |
| [v0.108.0](roadmap/v0.108.0.md) | Qualify incremental graph and consumer recovery. | Released |
| [v0.109.0](CHANGELOG.md#01090--more-dependable-live-data) | Improve CDC and differential refresh correctness. Qualify pgvector corpus maintenance, opt-in partition retention and published-package upgrades. | Released |

</details>

## Release constraints

- Preserve committed changes and transaction durability.
- Use differential refresh wherever supported. Keep whole-query `FULL` as a visible fallback of last resort.
- Keep `pg_trickle.full_refresh_strategy = 'locked'` and Shadow FULL execution
  contained. Preserve the SQL surface and v0.106.1 upgrade floor.
- Keep TimescaleDB support limited to the qualified configuration. Broader
  integration and Shadow FULL development continue independently.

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

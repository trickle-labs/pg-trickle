# pg_trickle roadmap

This page tracks current release work and longer-term direction. See
[CHANGELOG.md](CHANGELOG.md) for shipped releases and the linked release plans
for details.

## Current work

pg_trickle keeps PostgreSQL query results fresh through incremental view
maintenance. v0.109.0 shipped CDC and differential refresh correctness fixes,
pgvector corpus maintenance, and opt-in partition retention. v0.110.0 focuses
on core-engine performance, reliability and engineering efficiency; see its
[plan](plans/PLAN_0_110_0.md).

| Version | Focus | Status |
|---------|-------|--------|
| [v0.106.0](roadmap/v0.106.0.md) | Verify package support, pending-data upgrades, platform tiers, and database resource budgets with executed evidence. | Released |
| [v0.107.0](roadmap/v0.107.0.md) | Back support claims and operator procedures with runtime tests. | Released |
| [v0.108.0](roadmap/v0.108.0.md) | Qualify incremental graph and consumer recovery. | Released |
| [v0.109.0](CHANGELOG.md#01090--more-dependable-live-data) | Harden CDC and differential refresh correctness; qualify pgvector corpus maintenance, opt-in partition retention, and the published-package upgrade path. | Released |

| [v0.110.0](plans/PLAN_0_110_0.md) | Focused core-engine performance, reliability and engineering efficiency. | Planned |

## Release constraints

- Preserve committed changes and transaction durability.
- Use differential refresh wherever supported. Keep whole-query `FULL` as a visible fallback of last resort.
- The release includes the scoped pgvector work in #1394 and opt-in partition
  retention from #1416. Add no other SQL families, public contract versions,
  capture backends, integrations, or autonomous controller actions in this
  phase.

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

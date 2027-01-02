# pg_trickle — Architecture & Roadmap Index

> The implementation plan that used to live here is no longer retained. This
> file points to current planning and architecture documents.

## Active Planning Documents

| Document | Purpose |
|---|---|
| [ROADMAP.md](../ROADMAP.md) | Current release milestones and feature backlog |
| [PLAN_0_112_0.md](PLAN_0_112_0.md) | Planned v0.112.0 TimescaleDB hypertable source compatibility |
| [PLAN_0_111_0.md](PLAN_0_111_0.md) | v0.111.0 scheduler efficiency, refresh-engine performance and engineering reliability |
| [roadmap/](../roadmap/) | Per-version detailed roadmap files |
| [PLAN_0_110_0.md](PLAN_0_110_0.md) | v0.110.0 core-engine performance, reliability and engineering efficiency |
| [PLAN_0_105_0.md](PLAN_0_105_0.md) | v0.105.0 qualification contract and release evidence |
| [PLAN_0_105_1.md](PLAN_0_105_1.md) | v0.105.1 delegated Graph V1 authorization, runtime conformance, and recovery qualification |
| [PLAN_0_105_2.md](PLAN_0_105_2.md) | v0.105.2 package, upgrade, performance, and field validation |
| [pg-trickle assessment and pre-1.0 roadmap](pg-trickle-assessment-and-pre-1.0-roadmap.md) | September 2026 assessment that drives v0.99.0 through v0.105.2 |
| [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md) | System architecture and design overview |
| [INDEX.md](INDEX.md) | Full index of all plans, assessments, and ADRs |
| [adrs/](adrs/) | Architecture Decision Records |

## Suspended research

[Availability-preserving FULL handoff](performance/REPORT_FULL_REFRESH_PROGRAMME_SUSPENSION.md)
indexes decisions, preserved evidence, outstanding obligations and resumption
criteria. The [original design](PLAN_FULL_REFRESH_AVAILABILITY.md) remains
the contract reference. No release depends on feature delivery.

## Key Architecture Docs

| Document | Topic |
|---|---|
| [docs/DVM_OPERATORS.md](../docs/DVM_OPERATORS.md) | Differential view maintenance operators |
| [docs/DVM_REWRITE_RULES.md](../docs/DVM_REWRITE_RULES.md) | Rewrite rules for DVM |
| [docs/COST_MODEL.md](../docs/COST_MODEL.md) | Refresh cost model and AUTO-mode decision logic |
| [docs/GUC_CATALOG.md](../docs/GUC_CATALOG.md) | Generated GUC reference |
| [docs/LIMITATIONS.md](../docs/LIMITATIONS.md) | Known limitations and unsupported SQL patterns |
| [docs/COMPARISONS.md](../docs/COMPARISONS.md) | pg_trickle vs pg_ivm, Materialize, Feldera, DuckDB/DuckLake |
| [plans/PLAN_OVERALL_ASSESSMENT_14.md](https://github.com/trickle-labs/pg-trickle/blob/5ed05167/plans/PLAN_OVERALL_ASSESSMENT_14.md) | v0.74.0 deep-assessment findings (drives v0.72–v0.75 arc) |

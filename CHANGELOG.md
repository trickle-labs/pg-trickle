# Changelog

What's new in pg_trickle — written for everyone, not just developers.

Releases are listed newest first. The format is based on
[Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/), and the project
follows [Semantic Versioning](https://semver.org/) (see
[docs/RELEASE.md](docs/RELEASE.md)).

- **Upcoming work:** [ROADMAP.md](ROADMAP.md)
- **Upgrading & rollback:** [docs/UPGRADING.md](docs/UPGRADING.md) · [docs/ROLLBACK_RUNBOOK.md](docs/ROLLBACK_RUNBOOK.md) · [Upgrade E2E Cutoff Policy](#upgrade-e2e-cutoff-policy)

<details>
<summary><strong>Table of Contents</strong> — jump to any release (0.110.0 down to 0.1.0)</summary>

<!-- TOC start -->
- [Unreleased](#unreleased)
- [0.111.0 — Lower scheduler overhead, faster vector refreshes, and stronger qualification](#01110--lower-scheduler-overhead-faster-vector-refreshes-and-stronger-qualification)
- [0.110.0 — Lower-cost refreshes and stronger release assurance](#01100--lower-cost-refreshes-and-stronger-release-assurance)
- [0.109.0 — More dependable live data](#01090--more-dependable-live-data)
- [0.108.3 — Projected row identity and set-query safety](#01083--projected-row-identity-and-set-query-safety)
- [0.108.2 — Row identity, LATERAL, and MAINTAIN refresh access](#01082--row-identity-lateral-and-maintain-refresh-access)
- [0.108.1 — IMMEDIATE cascade consistency and recovery](#01081--immediate-cascade-consistency-and-recovery)
- [0.108.0 — Incremental graph and consumer recovery qualification](#01080--incremental-graph-and-consumer-recovery-qualification)
- [0.107.0 — Verified support and operator procedures](#01070--verified-support-and-operator-procedures)
- [0.106.1 — Same-pass graph maintenance](#01061--same-pass-graph-maintenance)
- [0.106.0 — Executed package qualification and database cost](#01060--executed-package-qualification-and-database-cost)
- [0.105.3 — Differential correctness and release qualification](#01053--differential-correctness-and-release-qualification)
- [0.105.2 — Package, upgrade, performance, and field validation](#01052--package-upgrade-performance-and-field-validation)
- [0.105.1 — Runtime conformance and recovery qualification](#01051--runtime-conformance-and-recovery-qualification)
- [0.105.0 — Qualification contract and release evidence](#01050--qualification-contract-and-release-evidence)
- [0.104.0 — Extension conformance and final feature freeze](#01040--extension-conformance-and-final-feature-freeze)
- [0.103.0 — Durable WAL receipts and workload budgets](#01030--durable-wal-receipts-and-workload-budgets)
- [0.102.0 — Output-sensitive delta performance](#01020--output-sensitive-delta-performance)
- [0.101.0 — Exact relational state and semantic depth](#01010--exact-relational-state-and-semantic-depth)
- [0.100.0 — Unified transactional IVM execution](#01000--unified-transactional-ivm-execution)
- [0.99.0 — Verified capabilities and product truth](#0990--verified-capabilities-and-product-truth)
- [0.98.1 — Qualified interim baseline](#0981--qualified-interim-baseline)
- [0.98.0 — Risk Containment and Contract Truth](#0980--risk-containment-and-contract-truth)
- [0.97.0 — Monitoring, Assurance & Packaging](#0970--monitoring-assurance--packaging)
- [0.96.0 — Defaults, Bounds & Diagnosis](#0960--defaults-bounds--diagnosis)
- [0.95.0 — Durable Typed Output Deltas](#0950--durable-typed-output-deltas)
- [0.94.0 — Strict Transactional Graph Refresh](#0940--strict-transactional-graph-refresh)
- [0.93.0 — Graph Contracts and External Ownership](#0930--graph-contracts-and-external-ownership)
- [0.92.0 — Backup, Restore, Upgrade & CDC Recovery](#0920--backup-restore-upgrade--cdc-recovery)
- [0.91.0 — Schema and Query Evolution](#0910--schema-and-query-evolution)
- [0.90.0 — Freshness Controller and Exact Freshness Evidence](#0900--freshness-controller-and-exact-freshness-evidence)
- [0.89.0 — Incremental Window Admission](#0890--incremental-window-admission)
- [0.88.0 — Vectorized Aggregates and Delta Planning](#0880--vectorized-aggregates-and-delta-planning)
- [0.87.17 — Versioned Row Identity V2 Hardening and Recreation](#08717--versioned-row-identity-v2-hardening-and-recreation)
- [0.87.16 — Versioned Row Identity V2 Engine Integration](#08716--versioned-row-identity-v2-engine-integration)
- [0.87.15 — Versioned Row Identity V2 Contracts](#08715--versioned-row-identity-v2-contracts)
- [0.87.14 — Correctness Program Completion](#08714--correctness-program-completion)
- [0.87.13 — pg_tide Outbox Boundary](#08713--pg_tide-outbox-boundary)
- [0.87.12 — Publication Security](#08712--publication-security)
- [0.87.11 — Snapshot Security](#08711--snapshot-security)
- [0.87.10 — Complete Lifecycle Policy](#08710--complete-lifecycle-policy)
- [0.87.9 — Core Lifecycle Security](#0879--core-lifecycle-security)
- [0.87.8 — Refresh Execution Identity](#0878--refresh-execution-identity)
- [0.87.7 — Security Context and Catalog Foundation](#0877--security-context-and-catalog-foundation)
- [0.87.6 — Deep Fuzzing, Shrinking, and Release Gate](#0876--deep-fuzzing-shrinking-and-release-gate)
- [0.87.5 — DVM Correctness Contracts and Semantic Coverage](#0875--dvm-correctness-contracts-and-semantic-coverage)
- [0.87.4 — Stateful and Metamorphic Correctness](#0874--stateful-and-metamorphic-correctness)
- [0.87.3 — Composition-Aware Differential Testing](#0873--composition-aware-differential-testing)
- [0.87.2 — Deterministic Reproduction and Regression Corpus](#0872--deterministic-reproduction-and-regression-corpus)
- [0.87.1 — Correctness Oracle Hardening](#0871--correctness-oracle-hardening)
- [0.87.0 — Low-Impact Refresh](#0870--low-impact-refresh)
- [0.86.0 — Product UX & Transparency](#0860--product-ux--transparency)
- [0.85.0 — Scheduler & Resource Resilience Gate](#0850--scheduler--resource-resilience-gate)
- [0.84.0 — Catalog, Privilege & Upgrade Integrity](#0840--catalog-privilege--upgrade-integrity)
- [0.83.0 — DVM Semantic Fidelity Gate](#0830--dvm-semantic-fidelity-gate)
- [0.81.1 — Non-superuser stream-table creation](#0811--non-superuser-stream-table-creation)
- [0.81.0 — Observability, Self-Tuning & Quick Wins](#0810--observability-self-tuning--quick-wins)
- [0.80.0 — Operational Excellence, Documentation Completeness & Final v1.0 Gate](#0800--operational-excellence-documentation-completeness--final-v10-gate)
- [0.79.0 — Code Quality, API Ergonomics & Security](#0790--code-quality-api-ergonomics--security)
- [0.78.0 — DVM Engine Root-Cause Fixes + Scheduler Intelligence](#0780--dvm-engine-root-cause-fixes--scheduler-intelligence)
- [0.77.0 — Correctness Stop-the-Line & DVM Proof Infrastructure](#0770--correctness-stop-the-line--dvm-proof-infrastructure)
- [0.75.0 — API Polish, Documentation Excellence & Developer Experience](#0750--api-polish-documentation-excellence--developer-experience)
- [0.74.0 — Test Coverage, CI Integrity & Security Hardening](#0740--test-coverage-ci-integrity--security-hardening)
- [0.73.0 — Monitoring Scalability, Operational Resilience & HOT-Friendly Storage](#0730--monitoring-scalability-operational-resilience--hot-friendly-storage)
- [0.72.0 — Frontier Durability & Catalog Correctness](#0720--frontier-durability--catalog-correctness)
- [0.71.0 — CI Truthfulness, Test Harness & Documentation Cleanup](#0710--ci-truthfulness-test-harness--documentation-cleanup)
- [0.70.0 — Scheduler, Validator & Security Hardening](#0700--scheduler-validator--security-hardening)
- [0.69.0 — DuckLake Sink Reliability & Security](#0690--ducklake-sink-reliability--security)
- [0.68.0 — Assessment-13 Correctness & Durability Sprint](#0680--assessment-13-correctness--durability-sprint)
- [0.67.0 — DuckLake Phase 3b: View Registration, Provenance & Ecosystem](#0670--ducklake-phase-3b-view-registration-provenance--ecosystem)
- [0.66.0 — DuckLake Phase 3a: Parquet Sink Infrastructure](#0660--ducklake-phase-3a-parquet-sink-infrastructure)
- [0.65.0 — DuckLake Phase 2: Change-Feed Adapter](#0650--ducklake-phase-2-change-feed-adapter)
- [0.64.0 — DuckLake Ecosystem Phase 1](#0640--ducklake-ecosystem-phase-1)
- [0.63.0 — Fused Multi-Node Refresh](#0630--fused-multi-node-refresh)
- [0.62.0 — Scheduler Throughput & pg_aqueduct Prerequisites](#0620--scheduler-throughput--pg_aqueduct-prerequisites)
- [0.61.0 — DX, Documentation & Final Pre-1.0 Polish](#0610--dx-documentation--final-pre-10-polish)
- [0.60.0 — Code Quality, Test Coverage & CI](#0600--code-quality-test-coverage--ci)
- [0.59.0 — Performance & Observability](#0590--performance--observability)
- [0.58.0 — Security & Correctness Hardening](#0580--security--correctness-hardening)
- [0.57.0 — Documentation Excellence](#0570--documentation-excellence)
- [0.56.0 — Documentation Foundation](#0560--documentation-foundation)
- [0.55.0 — Final Pre-1.0 Polish](#0550--final-pre-10-polish)
- [0.54.0 — DVM Engine Hardening](#0540--dvm-engine-hardening)
- [0.53.0 — Unit Test Depth Sweep](#0530--unit-test-depth-sweep)
- [0.52.0 — DVM Hot-Path Performance](#0520--dvm-hot-path-performance)
- [0.51.0 — Citus Chaos Resilience & Documentation Truth](#0510--citus-chaos-resilience--documentation-truth)
- [0.50.0 — Performance, Security & Operational Hardening](#0500--performance-security--operational-hardening)
- [0.49.1 — Repository Migration to trickle-labs/pg-trickle](#0491--repository-migration-to-trickle-labspg-trickle)
- [0.49.0 — Test Infrastructure Hardening & Scheduler Decomposition](#0490--test-infrastructure-hardening--scheduler-decomposition)
- [0.48.0 — Complete Embedding Programme: Hybrid Search, Sparse Vectors & Ergonomic API](#0480--complete-embedding-programme-hybrid-search-sparse-vectors--ergonomic-api)
- [0.47.0 — Embedding Pipeline Infrastructure & ANN Maintenance](#0470--embedding-pipeline-infrastructure--ann-maintenance)
- [0.46.0 — Extract `pg_tide`: Standalone Outbox, Inbox & Relay](#0460--extract-pg_tide-standalone-outbox-inbox--relay)
- [0.45.0 — Operational Readiness, Scalability & CI Completeness](#0450--operational-readiness-scalability--ci-completeness)
- [0.44.0 — Security Hardening & Code Quality](#0440--security-hardening--code-quality)
- [0.43.0 — D+I Change-Buffer Schema, GUC Tuning & WAL Diagnostics](#0430--di-change-buffer-schema-guc-tuning--wal-diagnostics)
- [0.42.0 — Repair API, Docs Overhaul & Test Infrastructure](#0420--repair-api-docs-overhaul--test-infrastructure)
- [0.41.0 — DVM Correctness: Structural Cache Keys, Placeholder Safety & WAL Transition Guards](#0410--dvm-correctness-structural-cache-keys-placeholder-safety--wal-transition-guards)
- [0.40.0 — Operator Trust, Maintainability & Release Confidence](#0400--operator-trust-maintainability--release-confidence)
- [0.39.0 — Operational Truthfulness & Distributed Hardening](#0390--operational-truthfulness--distributed-hardening)
- [0.38.0 — EC-01 Join Correctness Sprint](#0380--ec-01-join-correctness-sprint)
- [0.37.0 — pgVector Incremental Aggregates & Distributed Trace Propagation](#0370--pgvector-incremental-aggregates--distributed-trace-propagation)
- [0.36.0 — Structural Hardening, Performance & Temporal IVM](#0360--structural-hardening-performance--temporal-ivm)
- [0.35.0 — Hardening, Reactive Subscriptions & Relay Resilience](#0350--hardening-reactive-subscriptions--relay-resilience)
- [0.34.0 — Citus: Automated Distributed CDC Scheduler & Shard Recovery](#0340--citus-automated-distributed-cdc-scheduler--shard-recovery)
- [0.33.0 — Citus: Distributed Source CDC & Stream Tables](#0330--citus-distributed-source-cdc--stream-tables)
- [0.32.0 — Citus: Stable Naming & Per-Source Frontier Foundation](#0320--citus-stable-naming--per-source-frontier-foundation)
- [0.31.0 — Performance & Scheduler Intelligence](#0310--performance--scheduler-intelligence)
- [0.30.0 — Pre-GA Correctness & Stability Sprint](#0300--pre-ga-correctness--stability-sprint)
- [0.29.0 — Relay CLI (pgtrickle-relay)](#0290--relay-cli-pgtrickle-relay)
- [0.28.0 — Transactional Inbox & Outbox Patterns](#0280--transactional-inbox--outbox-patterns)
- [0.27.0 — Operability, Observability & DR](#0270--operability-observability--dr)
- [0.26.0 — Test & Concurrency Hardening](#0260--test--concurrency-hardening)
- [0.25.0 — Scheduler Scalability & Pooler Performance](#0250--scheduler-scalability--pooler-performance)
- [0.24.0 — Join Correctness & Durability Hardening](#0240--join-correctness--durability-hardening)
- [0.23.0 — Performance Tuning & Diagnostics](#0230--performance-tuning--diagnostics)
- [0.22.0 — Downstream CDC, Parallel Refresh & Predictive Cost Model](#0220--downstream-cdc-parallel-refresh--predictive-cost-model)
- [0.21.0 — Reliability, Safety & Operational Tools](#0210--reliability-safety--operational-tools)
- [0.20.0 — Self Monitoring](#0200--self-monitoring)
- [0.19.0 — Security, Scheduler Performance & Operator Convenience](#0190--security-scheduler-performance--operator-convenience)
- [0.18.0 — Hardening & Delta Performance](#0180--hardening--delta-performance)
- [0.17.0 — Query Intelligence & Stability](#0170--query-intelligence--stability)
- [0.16.0 — Performance & Refresh Optimization](#0160--performance--refresh-optimization)
- [0.15.0 — Interactive TUI, Bulk Create & Runaway-Refresh Protection](#0150--interactive-tui-bulk-create--runaway-refresh-protection)
- [0.14.0 — Tiered Scheduling, Diagnostics & TUI](#0140--tiered-scheduling-diagnostics--tui)
- [0.13.0 — Scalability Foundations & Full TPC-H Coverage](#0130--scalability-foundations--full-tpc-h-coverage)
- [0.12.0 — Join Correctness, Diagnostics & Reliability](#0120--join-correctness-diagnostics--reliability)
- [0.11.0 — Event-Driven Latency, Chain IVM & Observability Stack](#0110--event-driven-latency-chain-ivm--observability-stack)
- [0.10.0 — Cloud Deployment, PgBouncer & Query Engine Correctness](#0100--cloud-deployment-pgbouncer--query-engine-correctness)
- [0.9.0 — Incremental Aggregates & Smarter Scheduling](#090--incremental-aggregates--smarter-scheduling)
- [0.8.0 — Backup, Pooler Compatibility & Reliability](#080--backup-pooler-compatibility--reliability)
- [0.7.0 — Watermark Gating, Circular Pipelines & SQL Broadening](#070--watermark-gating-circular-pipelines--sql-broadening)
- [0.6.0 — Idempotent DDL, Partitioned Sources & dbt Integration](#060--idempotent-ddl-partitioned-sources--dbt-integration)
- [0.5.0 — Row-Level Security, Source Gating & Append-Only Fast Path](#050--row-level-security-source-gating--append-only-fast-path)
- [0.4.0 — Parallel Refresh & Statement-Level CDC Triggers](#040--parallel-refresh--statement-level-cdc-triggers)
- [0.3.0 — Incremental Correctness & Security Tooling](#030--incremental-correctness--security-tooling)
- [0.2.3 — Per-Table CDC Mode & WAL Lag Monitoring](#023--per-table-cdc-mode--wal-lag-monitoring)
- [0.2.2 — AUTO Refresh Mode & Query Alteration](#022--auto-refresh-mode--query-alteration)
- [0.2.1 — Safe Upgrades & Scheduling Improvements](#021--safe-upgrades--scheduling-improvements)
- [0.2.0 — Monitoring, IMMEDIATE Mode & Diamond Consistency](#020--monitoring-immediate-mode--diamond-consistency)
- [0.1.3 — TPC-H Correctness, Window Functions & Aggregate Fixes](#013--tpc-h-correctness-window-functions--aggregate-fixes)
- [0.1.2 — Incremental Correctness Fixes & Project Rename](#012--incremental-correctness-fixes--project-rename)
- [0.1.1 — CloudNativePG Image & Test Hardening](#011--cloudnativepg-image--test-hardening)
- [0.1.0 — Initial Release](#010--initial-release)
<!-- TOC end -->

</details>

---

## [Unreleased]

### Changed

- **Avoid counting every group during small AUTO refreshes.** With fewer than ten changes, pg_trickle skips the group count. When statistics are missing for larger batches, it stops counting as soon as it finds more groups than changes.

- **Choose when to see detailed refresh timings.** Differential refreshes now omit detailed profiling messages by default. Tools that read `[PGS_PROFILE]` or `[PGS_VECTOR_AGG]` can [enable profiling](docs/CONFIGURATION.md#pg_tricklelog_refresh_profile) with `SET pg_trickle.log_refresh_profile = on`. Manual refresh completion messages and refresh history are unchanged.

- **Keep TimescaleDB refreshes current through chunk changes.** For stream tables over hypertables (tables split into time-based chunks), pg_trickle checks that new chunk rows were captured before marking a refresh complete. Healthy chunk rollover stays incremental; populated attachment, removal, or uncertain capture triggers a protected rebuild from current source data. Broader compression lifecycle, conversion, and restore coverage remains under qualification.

- **Filter NULLs in TimescaleDB histograms.** A NULL reading can change bins when the scan order changes. Stream definitions now require `histogram(v, 0, 100, 4) FILTER (WHERE v IS NOT NULL)` or the same filter with your column and bounds. Review and rebuild affected definitions before trusting stored counts. See the [time-series SQL checks](docs/integrations/timescaledb-compatibility.md#time-series-sql-qualification-1665).

### Fixed

- **Suspend IMMEDIATE streams after native inheritance changes.** Adding or removing an inherited child now suspends affected IMMEDIATE stream tables and requires `resume_stream_table` to rebuild safely, so a manual refresh cannot certify stale source membership ([#1888](https://github.com/trickle-labs/pg-trickle/issues/1888)).

- **Preserve duplicate TopK winners.** Keyless rankings now add and remove individual copies when equal values cross the cutoff. Refresh counts and downstream consumers see the same changes.



- **Report changes to ranked results accurately.** When an ordered stream table uses `LIMIT`, a refresh could report unchanged winners as new rows and omit rows that left the ranking. Downstream tables now receive the changes between the previous and current results, including pages selected with `OFFSET`.

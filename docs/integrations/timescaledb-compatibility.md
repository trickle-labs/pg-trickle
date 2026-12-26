# TimescaleDB compatibility qualification

TimescaleDB remains optional. The stock PostgreSQL E2E image and default
installation path do not install or start TimescaleDB. The real-extension test
matrix and its pinned image identities are declared in
[`tests/release/timescaledb-compatibility-matrix.json`](../../tests/release/timescaledb-compatibility-matrix.json).
That file is the source for image builds, test selection, and release suite
configuration IDs.

## Qualified matrix

| Configuration | PostgreSQL | TimescaleDB | Qualification role |
|---|---:|---:|---|
| `timescaledb-pg18.7-2.31.2` | 18.7 | 2.31.2 | Older PostgreSQL 18 compatibility |
| `timescaledb-pg18.7-2.32.1` | 18.7 | 2.32.1 | Intermediate 2.32 release |
| `timescaledb-pg18.7-2.32.3` | 18.7 | 2.32.3 | Existing safety baseline and newest verified upstream release available on 2026-12-26 |
| `postgres-pg18.7-no-timescaledb` | 18.7 | absent | Heap, declarative partition, statement CDC, and native-retention control |

Each row pins the upstream image index digest and the supported Linux
architecture manifest digests. The runner checks the image label, architecture,
installed PostgreSQL minor version, installed TimescaleDB version, and exact
pg_trickle package payload before executing tests. The native control also
checks that the TimescaleDB control file and shared library are absent.

TimescaleDB 2.31.2 and 2.32.1 both provide PostgreSQL 18.7 compatible images;
the latter includes later upstream fixes. Version 2.32.3 is the existing
release qualification baseline and adds fixes after 2.32.1. The matrix records
the specific capability notes and expected upstream rejections for each row.
No release newer than 2.32.3 had a PostgreSQL 18 artifact available at the
qualification date. The owner approved three releases ending at 2.32.3;
forward qualification remains blocked until upstream publishes another
compatible image.

## Running qualification

Build an approved TimescaleDB E2E image by stable configuration ID:

```sh
tests/build_e2e_timescaledb_image.sh timescaledb-pg18.7-2.32.3
```

Run one configuration or the required matrix. The runner rejects unknown IDs,
empty selections, mismatched versions or provenance, missing required tests,
skipped required tests, failed tests, and incomplete reports. Release
qualification uses zero retries and preserves the first execution log.

```sh
python3 scripts/run_release_timescaledb_suite.py \
  --configuration-id timescaledb-pg18.7-2.32.3 --report-dir qualification-logs/local
python3 scripts/run_release_timescaledb_suite.py --tier B --report-dir qualification-logs/local
python3 scripts/run_release_timescaledb_suite.py --all --report-dir qualification-logs/local
```

Tier B includes all three TimescaleDB configurations and the native PostgreSQL
control. The E2E image builder for ordinary PostgreSQL is independent and does
not include TimescaleDB.

## CI tiers

[`timescaledb-compatibility.yml`](../../.github/workflows/timescaledb-compatibility.yml)
provides the sustained real-extension workflow:

- **Tier A** runs the newest verified TimescaleDB configuration and native
  PostgreSQL controls on relevant PR paths. It keeps unrelated PRs out of the
  multi-version job set.
- **Tier B** runs the complete declared matrix weekly and on manual dispatch.
  Dispatch can target one stable configuration ID. Each configuration has an
  independent job, zero retries, a machine-readable qualification report, and
  retained logs and package evidence. Artifact retention is 90 days.
- **Tier C** is prepared in the existing release qualification workflow. Its
  release rows refer to compatibility configuration IDs, build the exact
  package candidate image, and remain gated by the release version. It does
  not publish a release or declare a candidate ready.

The PR path filter is limited to TimescaleDB compatibility infrastructure,
the relevant E2E suites, and runtime CDC, topology, refresh, and DVM code.
Only PR runs cancel superseded runs. Scheduled and manual qualification runs
retain their evidence independently.

## Reusable E2E evidence

[`tests/e2e/timescaledb.rs`](../../tests/e2e/timescaledb.rs) reuses the existing
E2E database harness and shared exact oracle. It provides hypertable setup,
bidirectional `EXCEPT ALL` result comparison, exact root and logical chunk CDC
trigger inventory, pending change-buffer counts, source and consumer frontiers,
and refresh history assertions. The oracle negative control checks missing,
excess, duplicate, and NULL multiplicities. Refresh assertions require active
status, requested and effective modes, completed action, a non-FULL
differential strategy, no FULL fallback, and no pending reinitialization.
Additional helpers check refresh reason text, frontier advancement, and absence
of new unnecessary reinitializations.

The preserved safety suite covers row CDC selection, independent consumers,
trigger rebuild with outstanding CDC, rowstore and columnstore DML, chunk
drop/detach and detached writes, zero-DML topology change recovery, retention
policy behavior, WAL and IMMEDIATE admission/conversion behavior, rollback,
concurrent refresh, restart and extension installation order, and restricted
roles. The ordinary PostgreSQL control covers heap tables, declarative
partitions, statement CDC, native partition retention, and spoofed TimescaleDB
metadata without installing TimescaleDB.

## Bounded rollover smoke baseline

The smoke uses the same bounded workload on each TimescaleDB version: 500
initial rows and ten batches of 500 inserts, with an update in the previous
chunk per batch; it refreshes one consumer after every batch and a second at
batches 3, 6, 9, and 10. It then performs DML on a compressed chunk. The report
records throughput, refresh latency, strategy counts, buffer growth, metadata
query time, and source and consumer frontiers. Initial FULL refreshes are
reported separately from maintenance refreshes. A final result match alone is
not treated as differential evidence.

The v0.111.0 package produced this one-run local arm64 baseline on PostgreSQL
18.7. Each run started with 500 rows, inserted 5,000 more, and observed 11
logical chunks. `merge` counts are maintenance strategies; `FULL` counts are
the two expected initial stream-table builds.

| TimescaleDB | Ingest rows/s | Total refresh ms | Median ms | p95 ms | Strategies | Maintenance FULL | REINITIALIZE | Buffer initial / peak / final | Metadata ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 2.31.2 | 16,352 | 478.3 | 28.9 | 44.5 | FULL 2, merge 16 | 0 | 0 | 1 / 2,009 / 3 | 45.8 |
| 2.32.1 | 16,666 | 496.3 | 29.9 | 45.0 | FULL 2, merge 16 | 0 | 0 | 1 / 2,009 / 3 | 49.5 |
| 2.32.3 | 18,477 | 457.3 | 27.3 | 41.1 | FULL 2, merge 16 | 0 | 0 | 1 / 2,009 / 3 | 41.0 |

These are characterization samples from one host, not a performance claim or
release budget. They show no maintenance FULL refresh or unnecessary
reinitialization in this bounded rollover workload.

The re-executed v0.111.0 runtime measurements, image IDs, package and source
identities, exact commands and cases, raw execution logs, and first-attempt
failures are preserved under
[`tests/release/evidence/v0.111.0-timescaledb-baseline/`](../../tests/release/evidence/v0.111.0-timescaledb-baseline/).
These measurements are historical v0.111.0 baseline evidence, not v0.112.0
qualification. They establish no numerical performance budget; identical
workloads must be compared before proposing release thresholds.

## Time-series SQL qualification (#1665)

The candidate matrix runs seven cases in
[`e2e_timescaledb_sql_tests`](../../tests/e2e_timescaledb_sql_tests.rs) in
addition to the ten safety cases on each TimescaleDB image. The stock control
does not install TimescaleDB. These are acceptance conditions for the current
implementation. A release claim requires passing reports for the exact package,
including the lifecycle combinations tracked in #1662.

| Expression or shape | FULL | DIFFERENTIAL | AUTO | Case suffix |
|---|---|---|---|---|
| Hourly `time_bucket(interval, timestamptz)` by device with count, sum, average, min and max | Native query | Delta with extrema repair | Differential | `rollups` |
| `first(v,ts)`, `last(v,ts)` with grouped extrema | Native query | Affected groups | Differential | `rollups`, `aggregate_contract` |
| `histogram(v,0,100,4) FILTER (WHERE v IS NOT NULL)` | Native query | Affected groups | Differential | `rollups`, `aggregate_contract` |
| TimescaleDB histogram without a matching column null filter, or as a window aggregate | Rejected | Rejected | Rejected | `aggregate_contract` |
| `time_bucket_gapfill`, alone or with `locf` or `interpolate` | Native GapFill plan | Rejected | Configured FULL | `gapfill` |

SQL admission uses the analyzed PostgreSQL call. The tested bucket overloads
are immutable. Gap filling and its markers are volatile on the pinned images.
The normal volatility check blocks explicit incremental modes and selects FULL
for AUTO. A change to one observation can affect several synthetic buckets.
The tests require native GapFill plans, including leading, internal and trailing
gaps, and compare every row after anchor changes. Standalone marker calls
have no qualification as gap filling.

The bookend aggregates have no inverse transition. Use distinct ordering keys
or equal result values at ties. A different winning value among tied rows can
follow a change of scan order. A selected NULL is meaningful. Compare the
native query when changing nullable ordering keys. The histogram returns
`integer[]` with underflow and overflow bins. The pinned implementation can
count NULL inputs in different bins depending on scan order. An explicit
aggregate filter on the same simple column avoids passing such inputs to
the transition function. Use it even on a NOT NULL column. This check uses
the resolved aggregate OID and extension membership. Existing definitions
should be reviewed, changed and rebuilt before relying on their results.
The same check runs for stored FULL queries and protected reinitialization.

All three images reject reversed bounds with SQLSTATE `22023` and equal
bounds with `2201G`. Zero or negative bucket counts reach PostgreSQL's
`width_bucket` on 2.31.2 and 2.32.1 (`2201G`). TimescaleDB 2.32.3 rejects
them in the aggregate transition itself (`22023`).

The `boundaries` case exercises differential projections, predicates, grouping
by expression, alias and position, HAVING, a CTE and a subquery on a heap.
`joins_and_cascade` covers a dimension join, two hypertables and downstream
changes. `identity` uses TimescaleDB in a separate schema, a restricted creator,
a competing volatile overload, the captured search path and a restart.
The definition stores SQL and a search path. The test inspects resolved OIDs
within the database by analyzing that SQL again. OIDs are not portable
between installations. Keep defining schemas trusted and review dependencies
before replacing or moving extension objects.

### Reading a run

Read the configuration's `qualification.json` for package, image and exact
case results. The same artifact includes `sql-functions.json` for the
extension-owned overloads, `sql-<stream>.json` for query dependencies and
`sql-<stream>.jsonl` for refresh history and frontiers. A configured FULL
records `CONFIGURED_FULL`. A normal incremental refresh has a null reason.
The apply strategy (merge, explicit DML or pipeline) describes how changes
reach storage. Group rescans are part of differential execution. The exact
oracle compares native results in both directions with `EXCEPT ALL`, including
array elements, duplicate multiplicity and NULLs, without a numeric tolerance.

The `smoke` case writes `sql-smoke.json`. It starts with 4,096 rows over two
days, eight devices and one compressed chunk. Ten transactions alternate days.
Each inserts 16 readings, corrects a value, moves a reading to another hour
and deletes one. The three edits share a source group, so each batch affects
ten groups. Six consumers include a PostgreSQL `date_trunc` control.
The median and nearest-rank p95 cover ten client-observed refresh calls each.
Native planning and execution times come from `EXPLAIN ANALYZE` without
materialization or CDC costs. These samples establish no timing budget.

### Retention handoff (#1663)

The interval overloads tested on date, timestamp and timestamptz return the
same temporal type as the input. Integer buckets are scalar expressions only.
For a future retention proof bind the resolved overload, raw dimension,
interval, origin, offset and zone. Check both half-open endpoints of every
removed logical range against native boundaries and prove that surviving
ranges cannot contribute to any removed group. A shifted hour can straddle
a chunk boundary. Calendar months vary in length and a local day can span
23 or 25 hours. Check gaps and repeats in local time against absolute
instants. Reject ambiguous, partial or overlapping coverage. No
`date_trunc` alignment proof carries over. TRIM and RETAIN stay disabled.

Rerun after #1662 changes membership or capture. Required combinations include
first writes, rollover, cross-chunk moves, attachment, removal without DML,
protected recovery and independent consumers. Then repeat across conversion,
compression policies, recompression, replacement, restore and upgrades before
exact v0.112.0 package qualification.

## Scope boundary

This SQL qualification does not add hypertable lifecycle handling, TRIM or RETAIN support, new SQL APIs, a scheduler, a CDC
engine, or a mandatory TimescaleDB dependency. Continuous aggregates, Toolkit
state, and hypertable output storage remain outside this qualification.
Historical v0.109.0 qualification records remain unchanged and are not evidence
for v0.112.0.

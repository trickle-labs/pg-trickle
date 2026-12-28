# PR 3D TimescaleDB reconciliation evidence

Development evidence for PR 3D, not final v0.112.0 package qualification. This
records matched package comparisons, fixed-axis scaling, catalog-query
attribution, compression transitions, and raw samples. There is no runtime
source or SQL change in this workstream.

After main advanced to `e7de56c` with merged PR #1883, the focused ARM64
scaling and compression witnesses were rerun against the integrated candidate.
See the [merged-base follow-up](merged-base-342cd9c/README.md) for its image
identities, raw samples, and updated attribution.

## Baseline reconciliation and provenance

| Role | Revision |
|---|---|
| Pre-PR 2 comparison baseline | `8b5f9879d2999418b89fcd7e99e73b750e8d81de` |
| Qualified PR 2 runtime | `81a22149f2c81b2f6855c5c834339f043a15cc91` |
| Merged PR 2 | `352ea1c339e0d730e5ee69241ca1c7e43795242d` |
| Current integrated base / merged PR #1871 | `76ef6c2699d74e324f1671a325e66b7f58225e5e` |

The historical revisions were fetched and rebuilt. Baseline and PR 2
`pg_trickle.so` hashes match those retained by PR #1871, so these are
package-equivalent rebuilds. The current base package was built from the
integrated revision above. The PR 3D checkout has no `src/` or `sql/`
differences from that base.

| Package | Local image ID | Installed `pg_trickle.so` SHA-256 |
|---|---|---|
| Baseline `8b5f9879` | `sha256:fe31bf3eb07182c3d2029543b964c952775c2c48efaef91b9ec53e2f0562f1e6` | `75a1d193375e21d8163203601511dd776a5c49bfca665fb7b45aaf22dc239245` |
| PR 2 `81a22149` | `sha256:85a151897469fe9bf383ebf903824154e0f6f7d1e5dfee545cd010343b75e924` | `4068831cee47f968d15c96c667a2490c63322dff491425c5ddf5bd8144c3cdd6` |
| Current base `76ef6c26` | `sha256:a19e09cd25a184dba5c2ecf387d5a5609590fcef4e9f025139febad632cabf72` | `e199164590f900472a205e62699bee6881cf1f10186eb894cf91309a5e5f723f` |

The runner was an Apple M1 Pro, macOS 27.2.0, Docker Desktop 29.10.1, with 10
Docker CPUs and 16 GiB Docker memory. Containers used linux/arm64,
PostgreSQL 18.7, and the pinned image
`timescale/timescaledb-ha:pg18.7-ts2.32.3@sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067`.
The package builder was `pg_trickle_builder:pg18`, image
`sha256:751cae9dfa0437500c461d1d824eadbbe81fb05c50d8df405c2a4b3105facb76`.

The original PR 2 comparison reported 14,353 vs 13,151 ingest rows/s,
28.84/56.28 vs 60.43/72.42 ms ordinary refresh median/p95, and 499.46 vs
990.01 ms total refresh. Its topology/frontier observer reported 111.42 vs
249.44 ms. The later three-run PR #1871 comparison measured 29.9/44.5 ms and
497.8 ms for baseline, 48.9/58.4 ms and 805.9 ms for PR 2, and 49.2/61.0 ms
and 810.2 ms for then-current runtime. Observer times 117.9/112.2/117.7 ms
were test-harness queries, not authoritative runtime validation. The earlier
one-sample 2/1, 10/2, 30/4 staircase and combined compression snapshot did not
attribute independent scaling or recovery cause.

## Repeated matched smoke comparison

Each invocation used the following command, with the package tag and unique
JSON output path for that run:

```sh
DOCKER_DEFAULT_PLATFORM=linux/arm64 \
DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock \
PGS_E2E_IMAGE=pgt_pr3d_timescaledb:<baseline-8b5f9879|pr2-81a22149|current-76ef6c2> \
PGT_TIMESCALEDB_SMOKE_PATH=<unique-json-path> \
scripts/run_e2e_tests.sh --test e2e_timescaledb_tests \
  test_timescaledb_chunk_rollover_ingest_refresh_smoke --run-ignored all \
  --retries 0 --no-fail-fast
```

The three runs per package were ordered baseline → PR 2 → current,
current → PR 2 → baseline, and baseline → current → PR 2. All nine selected
invocations passed with zero retries. The workload used 5,500 source rows, 11
logical chunks, two consumers with different refresh cadence, rollover DML,
one columnstore conversion, and exact native-query multiset checks. Medians
and nearest-rank p95 pool 42 ordinary refresh samples; two post-compression
refreshes per run are reported separately.

Three package runs were fixed before measurement to match the existing
three-run comparison while all packages used the same runner and workload.
The 42 ordinary samples per package and their pooled percentiles are
descriptive repeatability evidence, not a precision confidence estimate.

| Package | Ingest rows/s median (range) | Total refresh ms median (range) | Ordinary refresh ms median / p95 | NO_DATA median ms | Post-compression refresh median ms | Harness observer median ms | Rollover reinits | Post-compression reinits | Peak/final buffer rows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Baseline | 17,065 (16,672–17,226) | 478.6 (465.3–506.9) | 28.21 / 47.31 | 13.04 | 24.24 | 117.68 | 0 | 0 | 2,009 / 3 |
| PR 2 | 16,663 (15,526–17,415) | 773.9 (754.9–787.5) | 47.60 / 54.61 | 28.62 | 43.70 | 99.47 | 0 | 2 per run | 2,009 / 1 |
| Current base | 17,312 (16,620–18,057) | 785.4 (758.7–798.4) | 48.45 / 59.14 | 29.66 | 43.37 | 115.14 | 0 | 2 per run | 2,009 / 1 |

Current-base ordinary-refresh median is 71.8% above this fresh baseline;
total refresh is 64.1% higher. PR 2 and current-base medians are close
relative to run spread. Ingest throughput overlaps across packages. This
confirms the material refresh regression on this controlled runner but does
not attribute all of it to reconciliation. The harness observer is separate
from authoritative validation and must not be added to runtime time.

Raw JSON and full logs are retained as
`paired-smoke/{baseline,pr2,current}-r1..r3.{json,log}.gz`.

## Fixed-axis scaling and observer comparison

The protocol fixed five independent fresh containers per instrumentation
mode. Order alternated instrumented/plain, plain/instrumented, instrumented/
plain, plain/instrumented, instrumented/plain. Every point used 5,500 source
rows, a 1-hour `time_bucket` sum, one warmup per consumer, five NO_DATA samples
and five one-row differential samples per consumer. Chunk count varied at one
consumer (2, 10, 30 chunks); consumer count varied at ten chunks (2, 4
consumers). Image, package, resources, setup, mutations, and query shape were
held fixed. Within-run samples are repeated observations, not independent
replicates. The pooled point sample counts are 25, 50, and 100 refreshes for
one, two, and four consumers respectively; p95 is nearest-rank.

| Point | NO_DATA instrumented median / p95 ms | NO_DATA plain median / p95 ms | Differential instrumented median / p95 ms | Differential plain median / p95 ms | Plain per-run median range, NO_DATA / diff ms |
|---|---:|---:|---:|---:|---:|
| 2 chunks / 1 consumer | 31.16 / 36.19 | 30.12 / 32.99 | 43.26 / 47.75 | 43.31 / 47.18 | 27.70–31.47 / 38.98–45.21 |
| 10 chunks / 1 consumer | 31.70 / 35.52 | 33.82 / 39.12 | 44.00 / 48.89 | 45.87 / 59.70 | 32.99–34.04 / 39.99–50.49 |
| 30 chunks / 1 consumer | 38.67 / 41.80 | 37.51 / 43.48 | 47.65 / 56.33 | 50.25 / 51.93 | 33.77–41.26 / 45.57–51.02 |
| 10 chunks / 2 consumers | 32.92 / 36.32 | 32.71 / 38.19 | 45.21 / 50.00 | 43.48 / 49.35 | 29.38–34.98 / 40.47–46.83 |
| 10 chunks / 4 consumers | 32.74 / 36.23 | 32.49 / 36.48 | 44.18 / 48.16 | 44.87 / 50.06 | 30.17–34.59 / 42.70–46.88 |

The 2-to-30 chunk samples show higher per-refresh medians with overlapping
per-run ranges. At ten chunks, per-consumer latency does not rise from two to
four consumers; total sequential consumer work does. This bounded matrix does
not establish asymptotic complexity. Instrumented/plain deltas change sign and
remain within observed run variation; no stable statistics instrumentation
penalty was shown.

Filtered nested-query statistics are a lower-bound view of named query
families. Median calls and total execution ms per refresh on the chunk axis:

| Chunks | Phase | All filtered calls / ms | Capture+trigger calls / ms | Classification calls | Dependency/frontier calls | Logical membership calls / ms | Relation identity calls / ms |
|---:|---|---:|---:|---:|---:|---:|---:|
| 2 | NO_DATA | 92 / 3.894 | 5 / 1.303 | 14 | 35 | 1 / 0.199 | 30 / 0.309 |
| 10 | NO_DATA | 108 / 4.073 | 5 / 1.375 | 14 | 35 | 1 / 0.235 | 46 / 0.416 |
| 30 | NO_DATA | 148 / 5.896 | 5 / 1.569 | 14 | 35 | 1 / 1.616 | 86 / 0.708 |
| 2 | DIFFERENTIAL | 121 / 4.141 | 5 / 1.338 | 14 | 46 | 1 / 0.203 | 48 / 0.391 |
| 10 | DIFFERENTIAL | 137 / 4.283 | 5 / 1.353 | 14 | 46 | 1 / 0.241 | 64 / 0.473 |
| 30 | DIFFERENTIAL | 177 / 6.197 | 5 / 1.569 | 14 | 46 | 1 / 1.653 | 104 / 0.738 |

Relation-identity calls grow by two per added chunk in these observations;
time rises from 0.309 to 0.708 ms for NO_DATA and 0.391 to 0.738 ms for
differential refresh. The single logical-membership query also takes longer
at 30 chunks. Named families account for about 3.9–6.2 ms per refresh here;
they do not explain the roughly 20 ms ordinary median increase versus the
baseline, and this filter is not a complete database profile. Capture-function
plus trigger validation appears five times per refresh, but code inspection
places checks at distinct lock, topology, and execution boundaries. Counts do
not prove removable duplicate work.

At ten chunks, filtered calls remain 108 for NO_DATA and 137 for differential
refresh at both consumer counts. Median filtered-family time is 4.319 / 4.728
ms at two consumers and 4.570 / 4.687 ms at four consumers. No CPU, memory,
lock-wait, or lock-hold measurements were taken.

With four consumers, one slow consumer lagged five committed one-row batches.
Its buffer count progressed `[2, 3, 4, 5, 6]`; after the other three consumers
caught up, the count remained six. This records only this bounded workload; it
does not establish a long-backlog bound or post-catch-up cleanup behavior.

Raw instrumented and plain observations are retained in
`scaling/confirm-scale-{i,u}-r1..r5.{json,log}.gz`.

The exact selected test command was
`scripts/run_e2e_tests.sh --test e2e_timescaledb_recovery_tests
test_timescaledb_topology_metadata_scales_with_chunks_and_consumers
--run-ignored all --retries 0 --no-fail-fast --no-capture`, with
`PGS_E2E_IMAGE=pgt_pr3d_timescaledb:current-76ef6c2`,
`PGT_TIMESCALEDB_SCALE_INSTRUMENT=1` for instrumented runs and `=0` for plain
runs, and a unique `PGT_TIMESCALEDB_SCALE_PATH` for every invocation. Both
modes used `DOCKER_DEFAULT_PLATFORM=linux/arm64` and
`DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock`.

## Compression-triggered recovery attribution

The installed-extension compression witness used the current-base package on
PostgreSQL 18.7 with TimescaleDB 2.31.2, 2.32.1, and 2.32.3. Each version
performed two `convert_to_columnstore` transitions with two consumers. It
captured logical membership, ranges and creation time, logical filenodes,
TimescaleDB catalog rows, physical chunk/backing relations, capture-function
body and attributes, trigger definitions and attributes, pending CDC records,
consumer frontiers, persisted topology, and subsequent refresh action/reason/
status.

All images are linux/arm64 and contain `pg_trickle.so` SHA-256
`e199164590f900472a205e62699bee6881cf1f10186eb894cf91309a5e5f723f`:

| TimescaleDB | Local image tag | Local image ID |
|---|---|---|
| 2.31.2 | `pg_trickle_e2e_timescaledb:2.31.2` | `sha256:990ccb504cec9f6490b1ec2c3d996a94d5fa8cdd262336e3842263b748f8d2ee` |
| 2.32.1 | `pg_trickle_e2e_timescaledb:2.32.1` | `sha256:fdef84dbb80524b02121c2eece9c9b4b8c78ba554858ebc58b10e30b855c4902` |
| 2.32.3 | `pgt_pr3d_timescaledb:current-76ef6c2` | `sha256:a19e09cd25a184dba5c2ecf387d5a5609590fcef4e9f025139febad632cabf72` |

The final command used `DOCKER_DEFAULT_PLATFORM=linux/arm64`, the Docker
Desktop socket above, the corresponding `PGS_E2E_IMAGE`, and
`scripts/run_e2e_tests.sh --test e2e_timescaledb_tests
test_timescaledb_columnstore_policy_and_conversion_distinguishes_continuity
--run-ignored all --retries 0 --no-fail-fast --no-capture`.

Across the six transitions, logical membership, ranges, creation metadata,
capture function identity/body/attributes, trigger inventory, exact pending
CDC records, frontiers, and persisted topology remained unchanged by the
storage operation. Logical chunk filenodes changed and a compressed backing
relation appeared. Each consumer completed a REINITIALIZE after each
conversion, taking 39.40–41.09 ms. Rowstore conversion controls did not change
logical filenodes and did not reinitialize.

The current topology comparison drops `is_compressed` but retains
`storage_identity`. The filenode change is therefore the isolated
persisted/live metadata difference that triggers recovery in these sequential
cases. The current reason string only says the stored stream-table definition
changed. This does not prove that filenode continuity can be ignored during
concurrent DML, DDL, attachment, removal, or replacement. **Disposition:
conservative recovery remains until equivalent capture-continuity protection
is proved.** No optimization was made.

Final full snapshots are retained in
`compression/pgt-pr3d-compression-{2.31.2,2.32.1,2.32.3}-final-r3.log.gz`.
Each file contains four transition records: rowstore and columnstore controls,
repeated twice. The six columnstore records each show identical logical,
capture, CDC, frontier, and persisted state before refresh, followed by two
completed reinitializations. The following stable refreshes were NO_DATA, and
subsequent DML was DIFFERENTIAL. Earlier successful snapshot attempts remain
in `compression/` as well.
Preliminary failed attempts are in `compression/attempts/`. The first attempt
selected zero tests because `--run-ignored all` was omitted; an early catalog
query also used an unavailable column name. Corrected zero-retry executions
passed. Failed attempts are not counted as evidence.

## Cost attribution and decision

The runtime classifies the source, locks source roots, obtains logical
topology observations, protects capture functions with transaction-held
catalog locks, inspects dependency/frontier state, and reconciles again at
execution boundaries. Topology is read again after a lock wait so changes
committed during the wait are included. These checks guard distinct races.
There is no lock-contention experiment separating acquisition wait from
required lock-hold duration, and the benchmark does not prove these checks are
redundant.

Harness observation queries ran after the timed refresh and are reported
separately. Alternating instrumented/plain containers showed no stable
`pg_stat_statements` penalty. No permanent diagnostics, persistent cache, or
deduplication/reuse optimization has both a measured material benefit and an
equivalent snapshot/locking proof. The narrow result is measurement plus
stronger lifecycle evidence.

Ordinary rollover stayed at zero reinitializations in all nine paired smoke
runs. Exact native-query multiset assertions passed. The targeted installed-
extension control `test_timescaledb_repro_1656_auto_row_cdc_rebuild_columnstore_and_heap_control`
passed on current-base PostgreSQL 18.7 / TimescaleDB 2.32.3 arm64 (one case,
zero retries); it exercises native heap and declarative partition controls
alongside columnstore behavior. Final output is `native-control-final.log`. Two
earlier invocations failed before test startup: one used `PGT_E2E_IMAGE`
instead of `PGS_E2E_IMAGE`; another omitted `DOCKER_DEFAULT_PLATFORM=linux/arm64`
and Testcontainers requested an unavailable image platform. The corrected
invocation passed. No native PostgreSQL performance or S1 run was made because
runtime code is unchanged.

No numeric performance budget is an accepted threshold. Evidence for release
discussion is a current median ordinary-refresh result about 72% above the
rebuilt historical baseline on this runner, named filtered metadata families
accounting for 3.9–6.2 ms in a separate scaling workload, and two conservative
reinitializations per compression transition. Any proposed budget should
separately address ordinary refresh, idle validation, consumer scaling, ingest
overhead, and required recovery. A release-owner decision remains on
acceptable ordinary overhead and whether future work should add phase timing
or prove a narrow physical-identity continuity rule. These are open release
considerations, not measured thresholds.

PR 3A owns broader lifecycle/concurrency qualification. PR 5b retains trusted
logical-membership and protected revalidation for retention, with uncertainty
routed to recovery; this evidence does not authorize observation reuse across
transactions or consumers. Hypertable retention execution remains out of
scope. Retention-relevant findings belong in #1663 and unresolved performance
disposition in #1662.

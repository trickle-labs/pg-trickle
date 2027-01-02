# PR #1871 continuation qualification evidence

This directory contains current-candidate raw samples for the PR2 5,500-row
smoke and the bounded chunk/consumer scaling witness. The E2E package reports
pg_trickle 0.111.0. It is a development candidate, not final v0.112.0 package
qualification.

## Provenance

All current-candidate measurements used source
`f51ef3281ab5406a9cd7c566509a69c06a06457e`, PostgreSQL 18.7 in linux/arm64
containers, a macOS 27.2.1 arm64 runner, and the `pg_trickle_builder:pg18` image
`sha256:eb948039895f6ba90e23c9e1594f191c55abf3433939d327820ad7dec9f156dc`,
and the pinned PostgreSQL base
`postgres:18.7-bookworm@sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f`.
The installed `pg_trickle.so` SHA-256 is
`4c05cd409cd65c10473b282e933739130274eadd8e4b789e9707b74efa56bbef` in each
current-candidate image.

| TimescaleDB | Current-candidate image | Image ID | Pinned arm64 base manifest |
|---:|---|---|---|
| 2.31.2 | `pgt_pr2bench:candidate-f51ef328-ts2.31.2` | `sha256:9003943df6e649d47351171d67d0a9dbddeb9cccfa05d2f256b47424b4c55e7c` | `sha256:6249ba4115d00aaa9c21671e7f58991c7bc83435f391af197e628adb380335bf` |
| 2.32.1 | `pgt_pr2bench:candidate-f51ef328-ts2.32.1` | `sha256:d8e6d1bca8c119ed4533dbac0e7ecc6859a996e79bf21fa806ec605cd7d30a76` | `sha256:ae7a4d07308978ee51ced221288d6644fe6193df1159059fb74f86af6b040a17` |
| 2.32.3 | `pgt_pr2bench:candidate-f51ef328-ts2.32.3` | `sha256:c82ca89413e70520fb80804a7fddd8478f684efd27d44bdb213f2e5b6ceb5e7e` | `sha256:6707b596c7c1f8cd3bb8fad1871ba8234967b26fce9754ba1827bb05c03f403d` |

The 2.32.3 candidate image ID above is the manifest digest
`sha256:c82ca89413e70520fb80804a7fddd8478f684efd27d44bdb213f2e5b6ceb5e7e`.
All three current-candidate images use the same pg_trickle package hash.

## Repeated paired PR2 smoke

The exact test was
`test_timescaledb_chunk_rollover_ingest_refresh_smoke`. Each run used the
filtered command below with the matching package image and a unique JSON output
path:

```sh
DOCKER_DEFAULT_PLATFORM=linux/arm64 \
DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock \
PGS_E2E_IMAGE=pgt_pr2bench:<package-tag> \
PGT_TIMESCALEDB_SMOKE_PATH=<unique-json-path> \
scripts/run_e2e_tests.sh --test e2e_timescaledb_tests \
  test_timescaledb_chunk_rollover_ingest_refresh_smoke --run-ignored all \
  --retries 0 --no-fail-fast
```

Each package ran three times on the same macOS arm64 runner with linux/arm64
containers against PostgreSQL 18.7 / TimescaleDB 2.32.3. Execution order was baseline → PR2 runtime → current
candidate for rounds one and three, and current candidate → PR2 runtime →
baseline for round two. All nine filtered test invocations passed with zero
nextest retries. The first two attempts for baseline round one failed before
the test started because Testcontainers requested an arm64 local image with
the ambient `DOCKER_DEFAULT_PLATFORM=linux/amd64`; an explicit `DOCKER_HOST`
alone did not change that. After matching `DOCKER_DEFAULT_PLATFORM=linux/arm64`
to the verified image, the selected test passed. Those first-attempt failures
are not measurement samples. Earlier unfiltered reports remain under their
original `baseline-r*.json`, `pr2-runtime-r*.json` and `candidate-r*.json`
names, but are superseded for the paired comparison below.

| Package source | Image ID | `pg_trickle.so` SHA-256 |
|---|---|---|
| PR2 comparison baseline `8b5f9879d2999418b89fcd7e99e73b750e8d81de` | `sha256:62db07175812c07e8f59aa63c4770858467bfa057411583e1e09e904c52c4dc5` | `75a1d193375e21d8163203601511dd776a5c49bfca665fb7b45aaf22dc239245` |
| PR2 runtime `81a22149f2c81b2f6855c5c834339f043a15cc91` | `sha256:e288cd1df2de3f0531e5e864e1bbbba18e97c6c07ca0d70f9074cd384d02ec48` | `4068831cee47f968d15c96c667a2490c63322dff491425c5ddf5bd8144c3cdd6` |
| Current PR #1871 `f51ef3281ab5406a9cd7c566509a69c06a06457e` | `sha256:c82ca89413e70520fb80804a7fddd8478f684efd27d44bdb213f2e5b6ceb5e7e` | `4c05cd409cd65c10473b282e933739130274eadd8e4b789e9707b74efa56bbef` |

The test uses 500 initial rows, ten 500-row ingest batches, 11 logical chunks,
two consumers and a compressed-chunk DML check. The table reports medians of
three run totals. Steady-state refresh median and p95 pool the 42 ordinary
rollover refresh observations (14 per run), excluding the two final
compression-transition refreshes per run.

| Package source | Ingest rows/s median (range) | Total refresh ms median (range) | Ordinary refresh ms median / p95 | No-data refresh ms median | Post-compression refresh ms median | Observation ms median | Ordinary rollover reinitializations | Post-compression reinitializations |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PR2 baseline | 17,066.5 (16,755.3–17,356.5) | 497.8 (486.6–507.7) | 29.9 / 44.5 | 14.0 | 23.5 | 117.9 | 0 | 0 |
| PR2 runtime | 17,284.1 (16,335.6–17,563.9) | 805.9 (804.8–811.3) | 48.9 / 58.4 | 29.9 | 47.6 | 112.2 | 0 | 2 per run |
| Current PR #1871 | 17,127.7 (16,043.5–17,165.0) | 810.2 (804.3–813.8) | 49.2 / 61.0 | 29.9 | 45.6 | 117.7 | 0 | 2 per run |

The current candidate's ordinary-refresh median is 65% above the paired
baseline median and its total refresh median is 63% above. The candidate and
PR2 runtime package measured similar ordinary refresh and total times. No PR3
runtime optimization was made; candidate-versus-PR2 differences include
intervening merged runtime changes and do not attribute cost to an individual
check. The observer time includes test-side frontier, buffer, status and
oracle queries; it is not authoritative topology-validation time.

Every run had two initial FULL materializations, zero maintenance FULLs, zero
ordinary rollover reinitializations, a peak buffer of 2,009 rows, and a final
buffer of one or three rows. The PR2 runtime and current candidate each
reinitialized both consumers after the compression transition in every run.
The compression lifecycle witness observed a changed combined snapshot of
logical chunk OIDs, creation times and relation filenodes during columnstore
conversion. It does not separate logical membership from physical filenode
changes, so the recovery cause remains unresolved and protected recovery is
retained; these samples do not justify removing it.

Raw exact-filter samples are `baseline-isolated-r1.json` through
`baseline-isolated-r3.json`, `pr2-runtime-isolated-r1.json` through
`pr2-runtime-isolated-r3.json`, and `candidate-isolated-r1.json` through
`candidate-isolated-r3.json`. Full logs are retained for eight successful runs;
the first corrected baseline round-one invocation output was returned directly
by the test runner and its raw JSON sample is retained.

## Chunk and consumer scaling

The current candidate scaling test preloaded `pg_stat_statements` in a dedicated
E2E container and enabled `pg_stat_statements.track = 'all'`. It used 2, 10
and 30 logical chunks with 1, 2 and 4 consumers respectively. Each consumer performed one no-data
refresh and one one-row differential refresh. These 2/1, 10/2 and 30/4 points
form a combined chunk/consumer workload staircase; they do not isolate either
variable. Each measurement is one bounded run per declared TimescaleDB version,
not a cross-version performance claim.

| TimescaleDB | Chunks / consumers | No-data median ms | Differential median ms | Matching filtered nested-query calls per refresh | Matching filtered nested-query time per differential refresh ms | Buffer peak / final |
|---:|---:|---:|---:|---:|---:|---:|
| 2.31.2 | 2 / 1 | 35.25 | 41.22 | 13 | 1.94 | 2 / 2 |
| 2.31.2 | 10 / 2 | 32.25 | 37.17 | 13 | 1.98 | 2 / 2 |
| 2.31.2 | 30 / 4 | 35.20 | 43.54 | 13 | 2.64 | 2 / 2 |
| 2.32.1 | 2 / 1 | 30.33 | 35.64 | 13 | 1.73 | 2 / 2 |
| 2.32.1 | 10 / 2 | 32.81 | 37.56 | 13 | 2.01 | 2 / 2 |
| 2.32.1 | 30 / 4 | 35.09 | 40.07 | 13 | 2.50 | 2 / 2 |
| 2.32.3 | 2 / 1 | 33.28 | 37.54 | 13 | 1.74 | 2 / 2 |
| 2.32.3 | 10 / 2 | 35.21 | 37.37 | 13 | 1.97 | 2 / 2 |
| 2.32.3 | 30 / 4 | 36.62 | 42.75 | 13 | 3.73 | 2 / 2 |

The 13-call count filters nested queries mentioning `pg_inherits`,
`timescaledb_information.chunks`, `pg_trigger`, or `pg_proc`. It is stable
across these combined workload points, while measured latency varies. This
does not count all metadata work, measure lock wait, establish separate
chunk-count or consumer-count scaling, or show that the remaining end-to-end
overhead is all metadata work.

Final raw per-version JSON reports are `scale-final-2.31.2.json`,
`scale-final-2.32.1.json` and `scale-final-2.32.3.json`, with matching `.log`
files. Older `scale-*.json` and `scale-exact-*` files in this directory are
superseded attempts; use only the `scale-final-*` reports for the completed
startup-preloaded witness. An earlier 2.32.1 attempt failed after restart because Docker Desktop
reported no mapped port; the final witness preloads `pg_stat_statements` at
container startup and passed without restarting.

## Continuation lifecycle and SQL witnesses

After the paired performance runs, the current test source added three
installed-extension witnesses. Each selected exactly one test with zero
nextest retries against each local candidate image above on PostgreSQL 18.7 /
TimescaleDB 2.31.2, 2.32.1 and 2.32.3. The test binary was built from
continuation source commit `d6ebc2d`; the installed extension package remains
the verified 0.111.0 candidate from `f51ef328`.

| Witness | Selected case | Run IDs by TimescaleDB 2.31.2 / 2.32.1 / 2.32.3 | Result |
|---|---|---|---|
| Native retention policy removal with two consumer frontiers | `e2e_timescaledb_tests::test_timescaledb_scheduled_zero_dml_drop_detach_and_concurrency` | `full-e2e-36232-1798378707` / `full-e2e-36351-1798378735` / `full-e2e-36370-1798378750` | 1/1 each; owner check, successful `run_job`, zero-DML removal, per-consumer protected recovery, retained slow-consumer CDC, exact output, later differential DML. |
| Split recovery, restart and committed CDC | `e2e_timescaledb_recovery_tests::test_timescaledb_independent_frontiers_survive_recovery_and_restart` | `full-e2e-36393-1798378778` / `full-e2e-36414-1798378782` / `full-e2e-36435-1798378786` | 1/1 each; independent frontiers, pending committed CDC across PostgreSQL restart, exact output and subsequent differential DML. |
| Time-bucket first-write and late historical chunk | `e2e_timescaledb_sql_tests::test_timescaledb_sql_rollups` | `full-e2e-36477-1798378797` / `full-e2e-36509-1798378816` / `full-e2e-36540-1798378834` | 1/1 each; first write creates a new chunk, late data creates a historical chunk, refresh remains differential and matches the exact oracle. |

The first unprivileged 2.31.2 retention invocation (`full-e2e-36139-1798378690`)
could not access the local Docker socket and did not reach the test assertion.
The escalated invocation is the passing first test execution for that image.
These focused local passes are not a full 26-case matrix; current-head hosted
Tier A/Tier B package qualification is still required.

## Persisted-data TimescaleDB upgrade

The supported Docker image procedure was executed on a disposable PostgreSQL
18.7 persistent volume mounted at `/var/lib/postgresql`, as required by the
PostgreSQL 18 image layout. The current-candidate pg_trickle package stayed at
0.111.0. A 2.31.2 hypertable had two chunks, a Differential stream table and a
committed CDC insertion pending at the image switch.

1. Started image `pgt_pr2bench:candidate-f51ef328-ts2.31.2` and created
   `upgrade_qual.h`, its stream table, and pending source row 3.
2. Stopped and removed that container without deleting its data volume. Started
   `pgt_pr2bench:candidate-f51ef328-ts2.32.1` on the same volume and ran
   `ALTER EXTENSION timescaledb UPDATE TO '2.32.1';`.
3. Verified PostgreSQL 18.7, TimescaleDB 2.32.1, relation OID 19405, the prior
   consumer frontier, 3 source rows, 2 materialized rows and 2 retained CDC
   buffer rows. Refresh completed as `DIFFERENTIAL` / `merge`, `needs_reinit`
   remained false, and bidirectional `EXCEPT ALL` returned zero rows.
4. Inserted row 4 in a new logical chunk, stopped the 2.32.1 container, and
   started `pgt_pr2bench:candidate-f51ef328-ts2.32.3` on the same volume. Ran
   `ALTER EXTENSION timescaledb UPDATE TO '2.32.3';`.
5. Verified 4 source rows, 3 materialized rows, 3 logical chunks and 3 retained
   CDC rows, then refreshed as `DIFFERENTIAL` / `merge`, with no reinit and
   zero bidirectional `EXCEPT ALL` differences. A subsequent UPDATE also
   refreshed differentially with exact equality.

This executes the chained 2.31.2 → 2.32.1 → 2.32.3 path with pending CDC at
both image transitions. A direct 2.31.2 → 2.32.3 image switch was not executed.
The witness uses rowstore chunks; compressed-data upgrades remain unqualified.
It does not test a pg_trickle package upgrade or the reverse extension order:
this development package identifies as 0.111.0, and the final 0.112.0 package
and update edge remain a separate release gate.

The first disposable start used the old `/var/lib/postgresql/data` mount and
PostgreSQL 18 rejected it before database initialization; the volume was
removed and the procedure rerun with the supported mount above. A separate
verification query referenced a nonexistent test helper and caused the
single-command seed transaction to roll back; the disposable seed was then
created in separate successful commands. No qualification data or user data
was lost.

## Current-head hosted Tier B development run

[TimescaleDB compatibility run 52120294368](https://github.com/trickle-labs/pg-trickle/actions/runs/52120294368)
completed on Linux amd64 with the exact candidate package from source commit
`fdb2b02d9584324fa3fa3be854754e7782578087`. Each declared TimescaleDB
configuration executed all 26 required cases: 26 passed, zero failed, zero
skipped, zero retries, and zero exclusions. Native PostgreSQL 18.7 executed
all 6 controls with the same zero failure/skip/retry/exclusion counts. The
first current-head attempt, run 52117641427, executed every TimescaleDB case
but failed the post-run report contract because the validator expected retired
percentile field names; the corrected candidate validator passed in this run.

The candidate package payload SHA-256 was
`1528e4dd7735cea6e56a3d4a23f06f7a9daef9379c003d41c5024c3405975e05`; the
installed PostgreSQL 18 `pg_trickle.so` SHA-256 was
`9754389dabf6fff85c975867a9294aa558f5a962b2505db87a7ceefb2144215c`. The
package still identifies as pg_trickle 0.111.0. These development results do
not qualify the exact v0.112.0 release package.

| Configuration | Pinned base image | Platform image digest | Built image ID | Cases |
|---|---|---|---|---:|
| PostgreSQL 18.7 / TimescaleDB 2.31.2 | `timescale/timescaledb-ha:pg18.7-ts2.31.2@sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e` | `sha256:3f6847035899cdb831e764da170032efb5646445a0996677db961d247613c5fb` | `sha256:c3ccc1d907fdd54cbd2407c222528f8936ec83aaad3713b6e89cc5adaa8db313` | 26/26 |
| PostgreSQL 18.7 / TimescaleDB 2.32.1 | `timescale/timescaledb-ha:pg18.7-ts2.32.1@sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2` | `sha256:5f5256bd9c4a4abb5f2f2b4a2b0048d6c6428bef5e39b34e9bafb92515001375` | `sha256:94ee35354329c5479e13792c4157c8a498b7b35dcb16b0972f8c16a6b99c1ba6` | 26/26 |
| PostgreSQL 18.7 / TimescaleDB 2.32.3 | `timescale/timescaledb-ha:pg18.7-ts2.32.3@sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067` | `sha256:4f582ce219161eb27749a0429a742ab8d7a80a3c7a0996ac93e090277ad8f35d` | `sha256:863898788f16b1d7180cc56f4c83b3cbc7fb1d7438a3b9c4fb1757328fd76194` | 26/26 |
| PostgreSQL 18.7 without TimescaleDB | `postgres:18.7-bookworm@sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f` | `sha256:a197bcc7150b0a7e35796ef0c110693cba6edd41e92b564cc50b976f17532423` | `sha256:a3db7388a75e851e3b8e3a665bdf9fa89619cfbe7d7185dc3acb87657830457d` | 6/6 |

This run's single smoke observation per TimescaleDB version is retained in
its workflow artifacts, not used as a paired performance comparison:

| TimescaleDB | Ingest rows/s | Refresh total ms | Ordinary median / p95 ms | Metadata observation ms | Rollover reinits | Compression reinits | Peak/final buffer rows |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2.31.2 | 13,078 | 1,031.7 | 59.1 / 120.9 | 106.4 | 0 | 2 | 2,009 / 1 |
| 2.32.1 | 14,850 | 1,306.9 | 74.6 / 135.0 | 124.8 | 0 | 2 | 2,009 / 1 |
| 2.32.3 | 8,602 | 1,491.8 | 89.3 / 114.6 | 152.2 | 0 | 2 | 2,009 / 1 |

The smoke run confirms zero ordinary-rollover reinitializations, two protected
post-compression reinitializations, no maintenance FULL refreshes, and bounded
buffers. Compression attribution remains unresolved: the witness's combined
chunk identity snapshot does not distinguish logical membership from physical
filenode changes. This Tier B run used the prior examined base and source
commit `fdb2b02`; later PR commits only corrected documentation and a CI
assertion string. The target `main` now includes intervening commits through
`d053ad64`, while this PR branch does not; integrated merge-queue evidence
remains required.

## Latest PR head Tier B run

[Run 52125194469](https://github.com/trickle-labs/pg-trickle/actions/runs/52125194469)
qualified the exact PR head `efea4bfc0d9ccaa006bdded2fe4ba4c5729c1bc8` on
Linux amd64. Reports recorded 26/26 required cases passed on each declared
TimescaleDB version and 6/6 native PostgreSQL controls passed; all
configurations had zero failed, skipped, retried, or excluded cases. The
TimescaleDB base-image digests and PostgreSQL 18.7 version match the table in
the preceding run section.

The exact package payload SHA-256 was
`0c366fe482a10cde4c1a5133a0f5acf46bc186c903205625b949ab0b727fba2d`; the
installed `pg_trickle.so` SHA-256 remained
`9754389dabf6fff85c975867a9294aa558f5a962b2505db87a7ceefb2144215c`. The
package identifies as pg_trickle 0.111.0, so it remains development evidence,
not final v0.112.0 qualification.

| Configuration | Built image ID | Cases |
|---|---|---:|
| PostgreSQL 18.7 / TimescaleDB 2.31.2 | `sha256:4b858b21dc72320f1180d0ea93510f3491aa5ee6cb324733beb1b66f303cf399` | 26/26 |
| PostgreSQL 18.7 / TimescaleDB 2.32.1 | `sha256:75a1b22794ad142c46f02bfadb06d0a7e4442b7e9efbbffa4a3248fc633e6e2f` | 26/26 |
| PostgreSQL 18.7 / TimescaleDB 2.32.3 | `sha256:95ff0f47ef55e0f013e02a7202c6b2b20befc54176de7c6578fb1612cc3fd108` | 26/26 |
| PostgreSQL 18.7 without TimescaleDB | `sha256:045be186280d8104f4b63b08f8ce2d3526f2046cda66aae48e62c7ebd6a2c906` | 6/6 |

The one-run smoke results are retained in the workflow artifacts and are not
cross-version performance comparisons:

| TimescaleDB | Ingest rows/s | Refresh total ms | Ordinary median / p95 ms | Metadata observation ms | Rollover reinits | Compression reinits | Peak/final buffer rows |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2.31.2 | 18,882 | 979.4 | 51.5 / 125.0 | 87.5 | 0 | 2 | 2,009 / 1 |
| 2.32.1 | 8,996 | 1,766.8 | 101.9 / 217.5 | 164.3 | 0 | 2 | 2,009 / 1 |
| 2.32.3 | 16,412 | 1,050.1 | 62.2 / 74.2 | 88.8 | 0 | 2 | 2,009 / 1 |

There were zero ordinary rollover reinitializations, zero maintenance FULL
refreshes, two conservative post-compression reinitializations, and a final
buffer of one row in each smoke report. Compression attribution remains
unresolved because the witness compares a combined chunk OID, creation-time,
and filenode snapshot. The current Tier B run still uses the previously
examined base `75edb67`; `main` is now at `d053ad64`, so queue qualification on
the integrated base remains required.

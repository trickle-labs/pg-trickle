# Shared consumer boundaries

Run the correctness case from the repository root with Docker, cargo-nextest
and the [build prerequisites](../../INSTALL.md). The build and runtime must
target the same architecture.

```sh
just build-e2e-image && PGT_BOUNDARY_SEED=20261226 scripts/run_e2e_tests.sh --test e2e_refresh_atomicity_tests --retries 0 --no-fail-fast test_refresh_seeded_shared_consumers_survive_restart
```

The [test](../../tests/e2e_refresh_atomicity_tests.rs) owns a disposable
PostgreSQL instance. The seed selects one of two identical NULL facts to move
and the amount of the new duplicates. The default moves row 1 and sets its
amount to 14. Replay the other row with seed 20261227.

1. Populate a projection, a slower join and an aggregate over the projection.
   Freeze the original native join. Remove and add one copy of a duplicate
   NULL in the reference and require the exact difference in each direction.
2. Move the selected fact to group 2, roll back a delete of all rows to a
   savepoint, delete row 3 and insert row 5. Freeze the native input.
3. Pause the projection at its input boundary. Verify the blocked backend,
   commit rows 6 and 7 on another connection, then release the refresh.
   Compare the projection and aggregate to the frozen input. The join still
   owes four inserts and two deletes.
4. Kill and restart PostgreSQL. Check the saved boundaries before advancing
   the fast branch and then the join. Compare with native queries on the
   now stationary input. Each manual refresh must cover its pending capture
   positions, change rows and report differential execution without full
   fallback. The test requires `explicit_dml` for the projection, `merge`
   for the aggregate and `explicit_dml_exact_join` for the join. A join
   repaired by reconciliation could otherwise hide an incorrect delta.

### Out-of-order commits and crash recovery

Run both schedules with the same seed. Use a fresh build for the checkout.

```sh
just build-e2e-image && PGT_BOUNDARY_SEED=20261226 scripts/run_e2e_tests.sh --test e2e_refresh_atomicity_tests --retries 0 --no-fail-fast --test-threads 1 -E 'test(=test_refresh_prepared_writer_fences_shared_consumers_across_restart) | test(=test_refresh_seeded_shared_consumers_survive_restart)'
```

The prepared-writer test updates row 4 to bucket 1 with a NULL amount
while the projection is paused in step 3. The capture position precedes
both new inserts. A manual refresh while the transaction is prepared must
record `NO_DATA`, stay below that position and still match the first cut.
The test commits just before the crash, commits after restart, then rolls
back after restart, each in a fresh cluster. If the decision survives as
pending, the same holdback must be observable again after restart. Commit
adds one delete and one insert to each source consumer's pending work.
Rollback leaves both counts unchanged.

### Longer checks

After the same image build, replay a trace or test physical recovery.
The trace runner accepts decimal or `0x` hexadecimal seeds. A nonempty
malformed seed fails before a trace starts. Use Bash integer arithmetic
for consecutive seeds to avoid scientific notation.

```sh
PGS_PROP_SEED=2026122701 PGS_PROP_CYCLES=128 PGS_PROP_INITIAL_ROWS=64 scripts/run_e2e_tests.sh --test e2e_property_dag_tests --test e2e_property_snapshot_tests --test e2e_property_zset_tests --retries 0 --no-fail-fast --test-threads 2 -E 'test(/^test_prop_/)'
PGS_PROP_CASES=4 PGS_PROP_CYCLES=128 scripts/run_e2e_tests.sh --test e2e_wal_receipt_recovery_tests --retries 0 --no-fail-fast --test-threads 1 -E 'test(=test_lifecycle_seeded_restore_lag_and_crash_preserve_committed_journal)'
scripts/run_e2e_tests.sh --test e2e_wal_receipt_recovery_tests --retries 0 --no-fail-fast --test-threads 1 -E 'test(/_basebackup_/) | test(/_pitr_/)'
```

The property traces check convergence. The WAL test records mutations
under `artifacts/lifecycle-histories` by default. The last command boots
three verified `pg_basebackup` copies. One checks suspension on a missing
logical slot. The other compares sealed and live groups with a journal
copied before partition removal. A third case verifies point-in-time
recovery. It archives WAL, moves a row between groups, advances only the
projection and inserts another row before creating a named restore point.
It then changes the input and advances both streams. After promotion at
the named point, the source must match the saved input. The projection
must still owe one image and the aggregate three. Each must catch up
differentially from its own boundary. The archive lives inside the
disposable test container. See the [restore guide](../../docs/BACKUP_AND_RESTORE.md).

## Measuring cost

```sh
bash benchmarks/consumer-boundaries/run.sh pg_trickle_e2e:latest
```

Use separate tagged images built from the revisions under comparison.
Run serially on the same host. The script starts a fresh isolated container
with two CPUs and 2 GiB RAM for each sample set. By default it times 30
committed 100-row inserts and 30 committed grouped refreshes with
PostgreSQL's wall clock. The second consumer catches up every fifth batch.
Samples taken after each grouped refresh and before any catch-up include
retained images, total buffer bytes, the dead tuple estimate and cumulative
autovacuum and autoanalyze counts. Percentiles use discrete ranks and
include the first batch.

The script requires the pending images to cycle from 100 to 500. It
checks the number of manual refreshes for each stream and requires
nonempty differential work without full fallback. It compares the public
columns of both streams to native SQL with `EXCEPT ALL` in both directions.
The original population check accepted `sum(v+1)` in place of `sum(v)`.
Discard timings if the script exits unsuccessfully.

The last lines give clock ticks per second followed by wall time in ns,
process start ticks, user ticks and system ticks for the database scheduler.
Subtract the first CPU tick sum from the last and divide by ticks per second.
Check that the start ticks match. This measures idle scheduling with two
24-hour streams over ten seconds. It excludes launcher and worker CPU.

### Longer runs and client calls

The optional arguments after the image are total batches (5 to 12,000 in
multiples of five) and batches per client call (a positive divisor of the
total, defaulting to the total). Keep the same client connection and
transaction boundaries in both runs. Capture stderr separately for the
per-refresh profiles.

```sh
bash benchmarks/consumer-boundaries/run.sh pg_trickle_e2e:latest 12000 12000 > single.txt 2> single.log
bash benchmarks/consumer-boundaries/run.sh pg_trickle_e2e:latest 12000 100 > chunked.txt 2> chunked.log
```

The first command returns to the client after all 12,000 batches. The
second returns every 100 batches. PostgreSQL statistics can lag during a
long call. Check the maintenance counters and physical size together.
Zero reported dead tuples alone cannot establish that a buffer is empty.
A change in client call size can change the maintenance work observed
during a run. Hold it fixed when comparing revisions.

### 12,000-batch comparison

[Raw stdout](samples-12000.txt.gz) contains four runs on 2026-12-27.
Use `gzip -dc benchmarks/consumer-boundaries/samples-12000.txt.gz` to
read all 48,000 batches. Each section starts with a label, the Docker
image ID, architecture and versions. The runs used the script at
`3f3510d6972709bb3df7d1fa7fa63cdfc6c5f6b6` and the same arm64 host
and PostgreSQL configuration as the shorter runs below.

- **Before** was `6c31e74842ffa106348116dd8040ce8b32e91130`.
- **After** used the runtime at `8d84f1aa179b2d7f0151a0c7ad24bac0ef0be265`
  from the test worktree at `61ce45593a9b17fa5fb494825a24d217c363f1b7`.
  It includes intervening changes to capture continuity checks.

The table follows execution order. The two latency columns give p50 and
p95 in milliseconds. CPU is idle scheduler time in ms over about ten
seconds. Bytes include the heap and indexes. Every run peaked at 500
retained images, passed all 14,400 manual refresh checks and matched both
native queries after the last catch-up.

| Image | Batches per call | Ingest | Fast refresh | CPU | Peak bytes | Final sampled bytes | Autovacuums observed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Before | 12000 | 0.557 / 0.716 | 26.334 / 36.928 | 390 | 182411264 | 182411264 | 0 |
| After | 12000 | 0.571 / 0.734 | 29.598 / 41.950 | 400 | 182411264 | 182411264 | 0 |
| After | 100 | 0.493 / 0.616 | 21.753 / 24.328 | 250 | 37265408 | 35209216 | 5 |
| Before | 100 | 0.489 / 0.589 | 19.503 / 21.889 | 260 | 42549248 | 38608896 | 4 |

Both images used less buffer space with shorter calls. Both comparisons
also showed higher refresh p95 on the later image. These are single runs
on a shared host. The two revisions differ in more than the health query.
This workload does not call it. Repeat in reverse order before attributing
the timing difference to any individual change.

## Original 30-batch comparison

The 24-hour investigation started 2026-12-26 20:40:59 UTC with a deadline
of 2026-12-27 20:40:59 UTC. Measurements on December 26 used an arm64 Mac
(10 CPUs, 32 GiB) with Docker Desktop (10 CPUs, 15.6 GiB) and
`DOCKER_DEFAULT_PLATFORM=linux/arm64`. Both images used the same builder,
PostgreSQL 18.7, pg_trickle 0.111.0, pgrx 0.18.0 and the existing full E2E
configuration with logical WAL. The workload used statement triggers and
logged buffers. No output delta consumers were configured.

- **Base** was main at `6c31e74842ffa106348116dd8040ce8b32e91130`.
- **Fixed** used the runtime source at `5960bbae3fba6272919da0c22f7e9cef1a110691`.
  The only runtime change is the health query. The load loop does not call it.

[Raw samples](samples.txt) include the initial baseline pilot separately,
then eight pairs in execution order, four starting with each image. Each
run starts with 10,000 rows and 50 groups. The table gives the median of
the eight per-run measurements on each side, excluding the pilot. Each
scheduler tick represents 10 ms of CPU.

| Measurement | Base | Fixed |
| --- | ---: | ---: |
| 100-row ingest p50 (ms) | 0.5445 | 0.5490 |
| 100-row ingest p95 (ms) | 0.7395 | 0.8405 |
| Fast refresh p50 (ms) | 16.9220 | 16.6900 |
| Fast refresh p95 (ms) | 18.0615 | 20.2075 |
| Idle scheduler CPU (ms in ~10 s) | 95 | 90 |
| Peak retained images | 500 | 500 |
| Buffer bytes after batch 30, before slow refresh | 516096 | 516096 |

In every run, retained images rose from 100 to 500 and returned to 100
by the next measurement after each catch-up. Storage still grew from
65,536 to 516,096 bytes. Refresh p95 was higher on the fixed image in
five of eight pairs. The pilot baseline p95 was 24.269 ms. Thirty batches
make p95 the second slowest observation and the host was shared. Repeat
with longer runs on an idle host before attributing a change in cost.

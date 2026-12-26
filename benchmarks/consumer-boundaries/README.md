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
   positions and report differential execution without full fallback.

## Measuring cost

```sh
bash benchmarks/consumer-boundaries/run.sh pg_trickle_e2e:latest
```

Use separate tagged images built from the revisions under comparison.
Run serially on the same host. The script starts a fresh isolated container
with two CPUs and 2 GiB RAM for each sample set. It times 30 committed
100-row inserts and 30 committed grouped refreshes with PostgreSQL's wall
clock. The second consumer catches up every fifth batch. Buffer image counts
and total relation bytes are taken just before that catch-up. Percentiles
use discrete ranks and include the first batch.

The last lines give clock ticks per second followed by wall time in ns,
process start ticks, user ticks and system ticks for the database scheduler.
Subtract the first CPU tick sum from the last and divide by ticks per second.
Check that the start ticks match. This measures idle scheduling with two
24-hour streams over ten seconds. It excludes launcher and worker CPU.

## Local comparison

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

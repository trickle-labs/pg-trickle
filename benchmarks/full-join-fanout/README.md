# Outer join counts under simultaneous changes

Started 2026-12-27 10:45:33 UTC on main `75edb67f0fa6e05a299c57437cd1e5c75db7dc8f`.
Deadline 2026-12-28 10:45:33 UTC. All databases were disposable.

## Replay the concurrent case

From the repository root, with the [test prerequisites](../../INSTALL.md)
and Docker running, build a fresh local image and run the single test.

```bash
just build-e2e-image && PGS_PROP_SEED=20261227 scripts/run_e2e_tests.sh --test e2e_differential_bound_tests --retries 0 --no-fail-fast -E 'test(=test_full_join_fanout_preserves_staggered_cuts)'
```

Use the native Docker platform. On the measured Apple Silicon host, we
set `export DOCKER_DEFAULT_PLATFORM=linux/arm64` because the shell default
was amd64. To change the seed, replace 20261227 with 20261226. The test
prints the seed and both SQL batches on failure.

[The fixture](../../tests/e2e_differential_bound_tests.rs) starts with
two identical left values and two identical right values for key 1,
unmatched rows on both sides and NULL keys. Both consumers use the same
source tables. The fast one groups a FULL JOIN, the slow one preserves
inner-join duplicates. A third stream sums the fast stream by key.

1. Move left row 2 (row 1 for the alternate seed) to key 3 with value 14.
   Delete all inputs inside a savepoint and roll back to it. Delete left
   row 3 and both right matches for key 1, then insert a right row for key 2.
   Commit and save the native FULL JOIN groups.
2. Stop the fast refresh at its input boundary. Wait for the database
   to confirm it is blocked. In another session move the last right row
   to key 3 and insert a left sibling and a right match for key 1. Commit
   before releasing the refresh.
3. Check the fast result against the saved groups. Check the slow result
   against its original four copies and the downstream result against
   the previous native groups. Refresh the downstream stream. Repeat for
   the fast consumer's second boundary, then catch up the slow one.

The oracle compares both directions with `EXCEPT ALL`. Removing or adding
one copy of `(1,NULL,5)` must yield exactly one difference in the expected
direction. The test also checks statement capture, inserted and deleted
images above each source frontier, advancement of the relevant LSNs and
completed differential strategies. The native downstream reference never
reads the maintained upstream rows.

## What failed

The first ungrouped probe used a protected FULL refresh. The grouped
case exercised the incremental path and left a stale padded row for key 1
on the baseline (six groups instead of five). Excluding an entire key
because one sibling changed suppressed the retraction of another row.
The same problem affected the last match in LEFT JOIN. The fix computes
padding transitions from both endpoints. Cached version 4 SQL is obsolete.

[Small regressions](../../tests/e2e_full_join_aggregate_tests.rs) also
cover two keys called `k` in opposite SELECT and GROUP BY order, and a
count or sum named after a grouping key. On the baseline a nested
`SELECT count(*) AS k, k AS ak FROM a GROUP BY k` could create a new
group instead of updating the count. Intermediate builds exposed incorrect
old counts, mixed qualification, a missing key during nested rescans and
a group index using the count. A LEFT JOIN with `USING (k)` must also
distinguish the merged key from the nullable right key.

## Existing data

The original group query could produce correct visible rows and still
encode the count as the row identity. Merely invalidating the SQL cache
would let the next insert leave two rows for one group. The installed
regression writes this previous ID, commits a new source row and checks
the repaired ID and a subsequent differential refresh.

For grouped projections where an aggregate reuses a key name, the
refresh checks stored GROUP_KEY identities before applying the delta.
A mismatch requests a protected rebuild under the existing FULL policy.
This check can read every stored group. Prefer distinct aggregate names
such as `count(*) AS copies`. Compare existing stream results against the
original query. Correct identities alone cannot detect previously wrong
counts. [Reinitialize](../../docs/SQL_REFERENCE.md#pgtricklereinitialize_stream_table)
affected streams only when history is reconstructible.

## Repeat the measurements

Build the baseline and candidate in separate clean checkouts using the
same builder and architecture. In each checkout substitute a unique tag.

```bash
tests/build_e2e_image.sh -t pg_trickle_e2e:outer-base --label org.opencontainers.image.revision="$(git rev-parse HEAD)"
```

Use `pg_trickle_e2e:outer-candidate` in the second checkout. With both
local images, replay the upgrade and check that exactly one of the four
streams needs a protected rebuild. This starts from actual baseline data,
including its original row IDs, and commits writes before stopping the
old server. The old and new containers use the same PostgreSQL 18 data
volume in succession. A strict graph must reject the rebuild. After
rollback the script checks both the manual refresh history and the client
messages for the repair and subsequent differential update. It removes
the disposable volume on exit.

```bash
bash benchmarks/full-join-fanout/restart.sh pg_trickle_e2e:outer-base pg_trickle_e2e:outer-candidate
```

Run both commands from the candidate checkout for each image. Use the
explicit tags because the build also writes `latest`.

```bash
bash benchmarks/full-join-fanout/run.sh pg_trickle_e2e:outer-base
bash benchmarks/consumer-boundaries/run.sh pg_trickle_e2e:outer-base 100 20
```

Measure the identity check separately on the candidate. This compares
two fresh counts over 10,000 groups. One reuses the group key name. Each
batch adds one row to the same group and alternates which stream runs first.

```bash
bash benchmarks/full-join-fanout/run.sh pg_trickle_e2e:outer-candidate identity.sql
```

The join workload should exit 3 on the baseline after printing the raw
rows. [replay.sql](replay.sql) starts with 10,000 orders and 9,900 items.
Odd batches add 100 orders and the first match for each of 100 keys.
Even batches remove those orders and matches. Each batch commits, manually
refreshes, commits again, and checks the grouped bag against PostgreSQL.
The oracle is outside the timed interval. A final guard requires 50
completed differential operations without a full fallback.

The [shared-consumer workload](../consumer-boundaries/run.sh) commits 100
rows per batch. The fast aggregate refreshes each time and the projection
every fifth batch. It checks pending image counts before catch-up, all 120
manual refreshes and final equality. The quiet interval samples scheduler
user and system CPU ticks over ten seconds. Relation bytes include allocated
pages and indexes. Retained image count and allocated space measure different
things.

## Measurement record

PostgreSQL 18.7, pg_trickle 0.111.0, pgrx 0.18.0, release build, preloaded
library, logical WAL and statement-level trigger capture. The Docker
Desktop 29.10.1 Linux arm64 VM on the shared Apple Silicon host had
10 CPUs and 15.6 GiB RAM. Each timed database had two CPUs and 2 GiB
RAM with no network. We ran the two workloads serially, first on the base,
twice on the candidate, then on the base again. Each run used a new
database. Timings include commits and cold samples. Percentiles below
use the nearest rank across both matching runs. The runs are local
observations. They provide no release throughput guarantee.

| Image | Source revision | Image ID (SHA-256) |
|---|---|---|
| Base | `75edb67f0fa6e05a299c57437cd1e5c75db7dc8f` | `b504d5e4df9c48c21e37e6409c0ab8fd97ead005ab063f76855f2fcc3ddbddfa` |
| Candidate | `b83bf13765041fabd35fca1a6c08223129f89a7b` | `b082dbd50cb5ebfb1aed0b86923bf4e9629a17002317beb69b391eaed6edfe48` |
| Before legacy guard | `914d70923c78e0c0196946d266aaaee7e645c426` | `875821141677729a9ce449d80d81b61d3b084cff42718a84cc30c32c3c40929e` |

The last image is used only for the identity cost comparison on a fresh
cluster. It failed the two-image restart with an old count-first stream.
The candidate passed. Three streams stayed incremental and one repaired
its mismatched ID before resuming differential maintenance.

The primary sample labels are `base1`, `candidate1`, `candidate2` and
`base2`. [Join rows](join.csv), [profiling fields](profile.csv),
[shared-buffer rows](shared.csv), [scheduler ticks](scheduler.csv)
and [alias timings](identity.csv) include the pilot runs, excluded from
the paired summary. The initial baseline `jbefore` printed 50 wrong
results then hit an ambiguous `status` in the benchmark's history
assertion. With that column qualified, `jbase` reached the explicit
mismatch exception. `before` is the initial shared-consumer measurement.
`identitypilot` ran before the legacy guard while the build was active.

| Workload and build | Batches | Ingest p50 / p95 (ms) | Refresh p50 / p95 (ms) | Wrong boundaries |
|---|---:|---:|---:|---:|
| FULL JOIN base | 100 | 0.939 / 1.251 | 115.911 / 130.583 | 100 |
| FULL JOIN candidate | 100 | 0.868 / 1.261 | 116.237 / 126.165 | 0 |
| Shared base | 200 | 0.610 / 0.849 | 20.906 / 23.790 | Final checks passed |
| Shared candidate | 200 | 0.571 / 0.779 | 20.455 / 22.467 | Final checks passed |

Each wrong join boundary had 100 extra and 100 missing grouped rows.
The candidate's median refresh took 0.326 ms longer. Merge execution
dominated the profile at 92.34 ms median on the base and 93.07 ms on
the candidate. The order of the runs mattered more than this difference.
There is no evidence here of a general speedup.

Both builds retained 100 to 500 images and grew from 65,536 to 1,572,864
allocated bytes per run. Scheduler CPU at 100 ticks per second was 60 and
40 ms on the base versus 50 and 40 ms on the candidate per ten-second
interval. A one-tick difference is too small to establish a gain.

The separate 24-batch identity comparison used the before-guard
`outer-fix8` and candidate `outer-fix9` images. With distinct names,
refresh p50/p95 was 16.182/17.248 ms before and 16.033/17.981 ms after.
With a collision, it was 16.228/16.780 ms before and 20.605/22.230 ms
after. Each run passed all 48 comparisons. A useful next measurement
would vary the group count and investigate whether a durable, transactionally
validated migration marker could avoid repeated identity checks without
trusting stale or rolled-back state.

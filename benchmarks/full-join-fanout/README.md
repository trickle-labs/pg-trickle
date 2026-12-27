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
volume in succession. The script removes that volume on exit.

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

The first command should exit 3 on the baseline after printing the raw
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

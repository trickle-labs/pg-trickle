# Polling snapshot rewrite witness (#1677)

This is the executable before/after witness for avoiding durable snapshot replacement when a polled image is unchanged. It measures source capture, SQL bag-difference scans, representation proof, snapshot and change-buffer writes, WAL, temporary blocks, refresh wall time, and snapshot filenode/size.

## Revisions and installed packages

All runs used the same test binary and PostgreSQL 18.7 E2E image shape on Linux amd64. Each run used a fresh dedicated PostgreSQL container, enabled `pg_stat_statements`, and ran the cases serially. Values below are the test's raw per-run output; milliseconds are `pg_stat_statements.total_exec_time` unless labeled refresh wall time.

| Package | Source revision | Docker image ID | Installed `pg_trickle.so` SHA-256 |
|---|---|---|---|
| v0.109.0 | installed release package | `sha256:5c25d00d109bd978d9c786abe59bf9b59ee65b54e1d8c039cae414bd76d6dd13` | `aaaaa52b79fed10a84eb0fbd35025e6e85458ce8377e78ce517d0f80351d662f` |
| Immediate base | `8eee31c6c6e689d089891cc28158054236902314` | `sha256:4959aa39e7a78ea68111b77ba06e8cb76f87b581cf9b98557357a33aefad43b5` | `aeff90f82456c2269c3c28aec9458cb7748dcb7fe1ee5e9844a785f2d556a85a` |
| Candidate | task source commit `7a66407` | `sha256:90bfcf32dec22c586e541ba36e82f86df883180675006b4adcc4b0c0469b696a` | `43c647af9680523f63d28f2d263df5afd9c2d16b724ebeec393f58b31c134545` |

The v0.109.0 run used the pre-existing installed package tag `pg_trickle_e2e:v0109-9c21-amd64-release-package`. The immediate-base and candidate images were built from their respective source trees, then pinned as `pg_trickle_e2e:baseline-1677` and `pg_trickle_e2e:candidate-1677` so later builds could not change the benchmark input. After these runs, the task branch was rebased from `8eee31c6c6e689d089891cc28158054236902314` onto `4fb72bbae66b53b644dd42414787bce531d194ed`. The rebase changed no `src/cdc/polling.rs` or E2E test content (verified with `git diff --quiet`); the pinned candidate package therefore contains the exact production source tested on the rebased task branch.

## Configuration and commands

The wide source has 25,000 rows and a 256-character payload (`repeat(md5(i::text), 8)`, approximately 272 bytes per row). The small source has 100 narrow integer rows (approximately 8 bytes per row). The mostly changed case updates one wide source row. The changed case updates all 25,000 wide source rows. The unchanged cases perform two consecutive polls. Each changed case performs one poll after refreshing its materialized view. The differential change ratio is set to `1` for changed cases so the workload stays differential.

The matrix is `polling_snapshot_noop_performance_witness` in `tests/e2e_differential_bound_tests.rs` and can be rerun with (the local PATH shim provides Python 3.12 and Bash 5.3; use your installed equivalents elsewhere):

```sh
PATH=/private/tmp/pg-trickle3-1677-bin:$PATH \
PGS_E2E_IMAGE=pg_trickle_e2e:candidate-1677 \
PGT_DISABLE_NEXTEST=1 \
scripts/run_e2e_tests.sh --test e2e_differential_bound_tests polling_snapshot_noop_performance_witness

PATH=/private/tmp/pg-trickle3-1677-bin:$PATH \
PGS_E2E_IMAGE=pg_trickle_e2e:baseline-1677 \
PGT_EXPECT_POLLING_SNAPSHOT_SKIP=0 PGT_DISABLE_NEXTEST=1 \
scripts/run_e2e_tests.sh --test e2e_differential_bound_tests polling_snapshot_noop_performance_witness
```

The environment switch only changes the test's expected baseline assertion; it does not change extension behavior. The candidate run defaults to requiring zero unchanged-image snapshot writes.

## Raw measurements

Each three-value list is run 1, run 2, run 3. Refresh values are per-poll wall milliseconds; unchanged rows list both poll times for each run. Snapshot tuples are `(filenode, bytes)`.

| Package | Workload | Source rows / source ms | Delta rows / WAL / delta ms | Snapshot inserts / WAL; truncates / WAL | CDC rows / WAL | Proof ms | Total WAL; temp blocks read/written | Refresh wall ms | Snapshot before → after |
|---|---|---|---|---|---|---|---|---|---|
| Base | Wide unchanged, 25k × 272B, 2 polls | 50,000 / 39.58, 32.46, 36.66 | 0 / 0 / 118.31, 108.39, 110.37 | 50,000 / 19,470,122; 2 / 5,846 | 0 / 0 | 0 | 39,092,903; 0 / 0 (run 1); 39,092,991; 0 / 0 (runs 2–3) | 222.37, 256.54; 212.50, 249.71; 207.48, 252.93 | (17730, 7,585,792) → (17752, 7,585,792) |
| Candidate | Wide unchanged, 25k × 272B, 2 polls | 50,000 / 37.68, 38.61, 27.77 | 0 / 0 / 110.63, 113.18, 103.06 | 0 / 0; 0 / 0 | 0 / 0 | 69.63, 76.62, 72.12 | 159,233; 0 / 0 (runs 1–2); 159,145; 0 / 0 (run 3) | 173.92, 230.96; 183.50, 239.99; 165.40, 222.63 | (17730, 7,585,792) → same |
| v0.109.0 | Wide unchanged, 25k × 272B, 2 polls | 50,000 / 36.22 | 0 / 0 / 111.54 | 50,000 / 19,470,122; 2 / 5,718 | 0 / 0 | 0 | 39,103,042; 0 / 0 | 219.01, 248.64 | (17730, 7,585,792) → (17752, 7,585,792) |
| Base | Small narrow unchanged, 100 × 8B, 2 polls | 200 / 0.13, 0.12, 0.16 | 0 / 0 / 0.14, 0.14, 0.14 | 200 / 25,580; 2 / 2,917 | 0 / 0 | 0 | 103,242; 0 / 0 (all runs) | 18.99, 18.87; 19.52, 20.16; 20.05, 19.60 | (17798, 8,192) → (17810, 8,192) |
| Candidate | Small narrow unchanged, 100 × 8B, 2 polls | 200 / 0.11, 0.15, 0.11 | 0 / 0 / 0.13, 0.13, 0.13 | 0 / 0; 0 / 0 | 0 / 0 | 0.21, 0.21, 0.22 | 46,248; 0 / 0 (all runs) | 19.05, 18.58; 18.54, 19.46; 19.38, 19.48 | (17790, 8,192) → same |
| Base | Mostly changed, 1 of 25k wide rows | 25,000 / 11.72, 11.11, 11.49 | 2 / 1,734 / 42.94, 42.11, 43.82 | 25,000 / 9,735,061; 1 / 2,844 | 2 / 1,734 | 0 | 19,673,077; 1,724 / 3,420 (run 1); 19,673,169; 19,673,185; 1,724 / 3,420 (runs 2–3) | 255.85, 261.26, 244.78 | (17752, 7,585,792) → (17828, 7,585,792) |
| Candidate | Mostly changed, 1 of 25k wide rows | 25,000 / 12.10, 12.20, 12.22 | 2 / 1,734 / 42.20, 44.07, 41.25 | 25,000 / 9,735,061; 1 / 2,874 | 2 / 1,734 | 0 | 19,664,828; 1,724 / 3,420 (run 1); 19,664,828; 19,664,908 (runs 2–3) | 269.12, 276.85, 250.76 | (17730, 7,585,792) → (17816, 7,585,792) |
| Base | Changed, all 25k wide rows | 25,000 / 13.98, 13.89, 14.83 | 50,000 / 44,863,201 / 447.88, 403.75, 423.95 | 25,000 / 9,977,869; 1 / 2,906 | 50,000 / 44,863,201 | 0 | 110,096,974; 8,058 / 14,754 (run 1); 110,097,064; 110,096,952 (runs 2–3) | 1,805.43, 1,647.18, 1,709.78 | (17828, 7,585,792) → (17863, 7,585,792) |
| Candidate | Changed, all 25k wide rows | 25,000 / 15.84, 18.66, 13.71 | 50,000 / 44,863,201 / 492.87, 434.30, 357.92 | 25,000 / 9,977,869; 1 / 2,844 | 50,000 / 44,863,201 | 0 | 110,095,330; 8,058 / 14,754 (run 1); 110,095,292; 110,095,248 (runs 2–3) | 1,944.23, 1,827.84, 1,672.91 | (17816, 7,585,792) → (17847, 7,585,792) |

For unchanged wide polls, the median of the three per-run average refresh times is 202.4 ms on candidate versus 231.1 ms on base (12.4% lower). Source capture and both SQL bag-difference scans remain present. The exact binary-image proof costs 69.6–76.6 ms for two polls, with the type-support preflight below 0.2 ms. Total database WAL falls from approximately 39.09 MB to 0.159 MB; the avoided snapshot INSERT and TRUNCATE account for 19,475,968 WAL bytes per two-poll run. Remaining WAL is catalog/history and other refresh bookkeeping.

Changed polls bypass the equivalence proof. Their refresh wall times were 4.6% higher on average for the one-row change and 5.5% higher for the all-row change across these three samples; delta work, persistent snapshot writes, CDC WAL and temporary blocks were otherwise equivalent. These shifts are within the run-to-run spread observed on the same host. All changed cases retained differential history and the expected aggregate values. After the single-row mutation, a second refresh returned `NO_DATA`, confirming the mutation was consumed once.

The wide unchanged candidate case recorded two `NO_DATA:COMPLETED` refreshes, final result `(25000, 25000)`, zero CDC rows, stable snapshot filenode/size, no snapshot INSERT or TRUNCATE, and one source capture per poll. Polling WAL is not expected to be zero.

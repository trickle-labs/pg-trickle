# Field regressions

Standalone reproductions of issues found while running pg_trickle on a PoC data warehouse
(PostgreSQL 18.7, about 20 stream tables, the largest with 25 M rows). Each script starts one
throwaway container, builds synthetic data with `generate_series`, and prints one result line:

```
PASS|FAIL|INCONCLUSIVE|ERROR <case> (pg_trickle <version>, <image>): <details>
```

Exit code 0 = pass, 1 = fail, 2 = inconclusive, 3 = a command of the script failed. The
container and its data volume are removed afterwards; `KEEP=1` keeps them. The image is taken from `IMAGE` (default `pg_trickle_e2e:latest`, built with
`tests/build_e2e_image.sh`). Any image with the official `postgres` entrypoint and pg_trickle
installed works; the scripts set `shared_preload_libraries` themselves.

```bash
IMAGE=pg_trickle_e2e:latest tests/repro/field-regressions/run_all.sh
IMAGE=pg_trickle_e2e:latest tests/repro/field-regressions/1552-bounded-source-copy.sh 1000000
```

| Script | Issue | Checks | Runtime |
|---|---|---|---|
| `1488-fused-chain-delta-loss.sh [on\|off]` | #1488, fixed by #1489 | A stream table over a stream table receives every upstream delta when the worker runs the pair as a fused chain | ~6 min |
| `1552-bounded-source-copy.sh [N]` | #1552, fixed by #1556 | An aggregate over a large 1:1 stream table stays correct and never materializes the whole upstream table (`CREATE TEMP TABLE __pgt_bound_*`). `G_AGG=max` checks the path that does read the bounded source | ~8 min |
| `1565-long-refresh-stalls-others.sh [N]` | #1565, fixed by #1572 | One long refresh does not stall an unrelated stream table for more than 30 s (schedule 5 s). `PG_EXTRA` passes extra `-c` settings | ~5 min |
| `1486-frontier-holdback.sh` | #1486, fixed by #1504 and #1540 | Rows arrive within 30 s while an unrelated reader snapshot or an unrelated open writer is held for 90 s (`HOLD`) | ~5 min |

The settings in each script (`cdc_trigger_mode = row`, `planner_aggressive = off`,
`refresh_strategy = 'differential'`, and so on) are those of the warehouse where the issue
showed up; the issues themselves are not specific to them as far as we know.

Timing-based checks use generous limits (30 s against a 5 s schedule), so they should not be
sensitive to slow CI machines. If the long refresh in the #1565 case finishes too quickly to
tell, that script reports `INCONCLUSIVE`; raise `N`.

## Results

8-core VM, Docker 27. pg_trickle built with `cargo pgrx package` from the version or commit
shown and installed into `postgres:18.7`. A dash means not run.

| Script | 0.108.3 | `main` 05fd0f1 | `main` 3732349 | `main` 0241d8e |
|---|---|---|---|---|
| 1488 | FAIL: s1 +6 000, g +1 000 | – | PASS: s1 +6 000, g +6 000 | PASS: s1 +6 000, g +6 000 |
| 1552 | – | FAIL: 10 bounded-source copies; g median 8.8 s, s1 68 ms | PASS: no copies; g median 1.6 s, s1 64 ms | PASS: no copies; g median 1.6 s, s1 60 ms |
| 1565 | – | – | FAIL: long refresh 98 s, st refreshed 0 times, longest gap 114 s | PASS: long refresh 89 s, st refreshed 15 times, longest gap 7 s |
| 1486 holdback | FAIL: none 1 s, reader 92 s, writer 92 s | – | PASS: none 1 s, reader 4-5 s, writer 4-5 s | PASS: none 1 s, reader 5 s, writer 4 s |

The #1488 failure is a wrong result (lost rows). The others are about cost (#1552: in both
runs s1 and g matched their defining queries) and latency (#1565, holdback).

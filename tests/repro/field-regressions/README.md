# Field Regressions

Standalone reproductions of real-world issues discovered in `pg_trickle` production and PoC
deployments (originally contributed by `@mmayr-kienbacher` in PR #1573 from a PostgreSQL 18.7
data-warehouse PoC with ~20 stream tables up to 25M rows, referencing `#1486`).

Each script launches one isolated throwaway Docker container directly from `IMAGE` (default
`pg_trickle_e2e:latest`, bypassing image-specific `/docker-entrypoint-initdb.d` assumptions),
generates synthetic data via `generate_series`, exercises real background scheduler and worker
execution, validates correctness and operational invariants, and emits one machine-readable line:

```text
PASS|FAIL|INCONCLUSIVE|ERROR <case> (pg_trickle <version>, <image>): <details>
```

## Role in the Testing Architecture

| Layer | Where | What it protects | When it runs |
|---|---|---|---|
| **Unit & Integration** | `src/` (`just test-unit`), `tests/` (`just test-integration`) | Pure logic, SQL parser/codegen, SPI & catalog contracts | Every PR |
| **Deterministic Rust E2E** | `tests/e2e_scheduler_tests.rs`, `tests/e2e_differential_bound_tests.rs`, `tests/e2e_long_txn_visibility_tests.rs`, etc. | Fine-grained CDC ordering, frontier barriers, exact bounds, chaos hooks | PR runtime changes / `just test-e2e` |
| **Field Regressions** | `tests/repro/field-regressions/` (`just test-field-regressions`) | Large-scale realistic workloads (100k–4M rows), fused chains, `pg_stat_statements` plans, real scheduler contention, multi-release image comparisons | Nightly schedule, `workflow_dispatch`, release qualification (PRs run `bash -n` / `shellcheck` / harness tests only) |
| **Release Qualification** | `tests/release/v0.109.0-qualification.json`, `scripts/run_release_field_regressions.py` | End-to-end validation of the packaged `pg_trickle_release_candidate:local` image with install attestation | Tag/manual `.github/workflows/release.yml` |

## Covered Scenarios

| Case ID(s) | Script | Issue / Fix PRs | What it verifies | Typical Runtime |
|---|---|---|---|---|
| `1488-on`, `1488-off` | `1488-fused-chain-delta-loss.sh [on\|off]` | `#1488` / `#1489` | Upstream CDC deltas are never silently dropped across fused worker chains (`UNION ALL` -> aggregate); checks bidirectional `EXCEPT ALL`, fused-chain scheduler execution, `DIFFERENTIAL`-only progress (0 post-init `FULL`), and successive batches | ~3.5–6 min |
| `1552-sum`, `1552-max` | `1552-bounded-source-copy.sh [N]` | `#1552` / `#1556` | Aggregates over a large 1:1 `UNION ALL` stream table maintain exact `EXCEPT ALL` equivalence across inserts + deletes without `CREATE TEMP TABLE __pgt_bound_*` copies or unscoped full-table `record_send` scans; distinguishes integer zero-staging (`V_TYPE=int`), numeric lazy staging (`V_TYPE=numeric`, `SUM`), and `MAX` lazy bounded-source rescans | ~5–8 min each |
| `1565-adaptive-off`, `1565-adaptive-on` | `1565-long-refresh-stalls-others.sh [N]` | `#1565` / `#1572` | A ~75–95s bulk differential refresh (`sa` + `ga`) does not starve an unrelated 5s stream table (`st`), verified with both `adaptive_workers=off` and `adaptive_workers=on` (verifying `adaptive_target >= 2` scaling when enabled), active feeder batches, real-time freshness lag, refresh gaps, and bidirectional `EXCEPT ALL` | ~4–5 min each |
| `1486-holdback` | `1486-frontier-holdback.sh` | `#1486` / `#1504`, `#1540` | A long unrelated `REPEATABLE READ` reader snapshot or unrelated table writer (`90s`) no longer blocks `s` beyond `30s` (verified active at arrival), while relevant-source uncommitted writer controls prove commit/rollback frontier fencing remains intact | ~4–6 min |

## Running Locally and Against Arbitrary Images

Prerequisites: Docker daemon with at least **4 CPUs and 8 GB RAM** allocated (workloads insert up to
4M rows and configure `shared_buffers=1GB`, `max_wal_size=4GB`). Full 6-variant execution takes
approximately **25–30 minutes** sequentially.

```bash
# 1. Build the local E2E image once (or pass an existing image ref)
./tests/build_e2e_image.sh

# 2. Run all 6 required variants via justfile or directly
just test-field-regressions
IMAGE=pg_trickle_e2e:latest tests/repro/field-regressions/run_all.sh --variants all

# 3. Fast / partial runs (core 4 cases, individual case, or scaled row count)
just test-field-regressions-fast
IMAGE=pg_trickle_e2e:latest tests/repro/field-regressions/run_all.sh --variants core
IMAGE=pg_trickle_e2e:latest tests/repro/field-regressions/run_all.sh --cases 1488-on,1565-adaptive-on
IMAGE=pg_trickle_e2e:latest G_AGG=max tests/repro/field-regressions/1552-bounded-source-copy.sh 1000000

# 4. Run against a historical image, pre-fix build, or release candidate
IMAGE=pg_trickle_e2e:pre-1572 KEEP_ON_FAILURE=1 tests/repro/field-regressions/1565-long-refresh-stalls-others.sh
IMAGE=pg_trickle_release_candidate:local tests/repro/field-regressions/run_all.sh --variants all
```

### Configuration Environment Variables

- **Harness (`common.sh` / `run_all.sh`)**:
  - `IMAGE` (default `pg_trickle_e2e:latest`): target PostgreSQL + `pg_trickle` image.
  - `KEEP=1`: keep the throwaway container and volume on exit.
  - `KEEP_ON_FAILURE=1`: keep the container and volume only when exit status is non-zero (`!= 0`).
  - `FIELD_ARTIFACTS_DIR`: directory for `results.tsv`, `summary.json`, and per-case diagnostics (defaults to `target/field-regressions/run-<timestamp>-<pid>` in `run_all.sh`).
  - `FIELD_VARIANTS` (`all` | `core`, default `all`) and `FIELD_CASES` (comma-separated case IDs).
  - `PG_START_TIMEOUT_SECS` (default `180`), `SCHEDULER_START_TIMEOUT_SECS` (default `90`), `SKIP_SCHEDULER_WAIT=1`.
  - `DOCKER_RUN_EXTRA`: extra flags forwarded to `docker run`.
  - `PGT_RELEASE_ATTESTATION_PATH` / `PGT_EXTENSION_DIR`: optional runtime binary attestation hook used by release qualification.
- **Per-script tunables**:
  - `1488-fused-chain-delta-loss.sh`: arg `on|off` (or `PARALLEL_REFRESH_MODE`), `N` (`100000`), `BATCH_SIZE` (`2000`), `BATCHES` (`3`).
  - `1552-bounded-source-copy.sh`: arg `N` (`3000000`), `G_AGG` (`sum`|`max`), `V_TYPE` (`numeric`|`int`), `BATCH_SIZE` (`1000`), `BATCHES` (`6`), `DELETE_COUNT` (`500`), `BATCH_INTERVAL_SECS` (`30`), `CONVERGE_TIMEOUT_SECS` (`180`).
  - `1565-long-refresh-stalls-others.sh`: arg `N` (`4000000`), `ADAPTIVE_WORKERS` (`off`|`on`), `PG_EXTRA`, `MAX_GAP_SECS` (`30`), `MIN_LONG_REFRESH_SECS` (`20`), `CONVERGE_TIMEOUT_SECS` (`240`).
  - `1486-frontier-holdback.sh`: `HOLD` (`90`), `ARRIVAL_LIMIT_SECS` (`30`), `CONTROL_HOLD_SECS` (`14`), `N` (`100000`).

## Exit Codes and Qualification Policy

| Exit Code | Status | Meaning | Suite / CI / Release Gate Behaviour |
|---|---|---|---|
| `0` | `PASS` | Regression conditions established and all invariants satisfied | Passes |
| `1` | `FAIL` | Correctness, full-source copy, FULL fallback, or latency SLA violation observed | Suite returns `1` (`FAIL` overrides `ERROR` and `INCONCLUSIVE`) |
| `2` | `INCONCLUSIVE` | Workload conditions were not established (e.g. long refresh finished too quickly, missing telemetry, background lock/snapshot did not establish) | Suite returns `2` (unless a `FAIL` or `ERROR` occurred); **fails** nightly CI and release qualification |
| `3` | `ERROR` | Container, Docker, SQL, signal interruption, or missing-result crash | Suite returns `3` (unless a `FAIL` occurred); **fails** nightly CI and release qualification |

`run_all.sh` enforces strict precedence (`FAIL (1)` > `ERROR (3)` > `INCONCLUSIVE (2)` > `PASS (0)`), and forces `ERROR (3)` if any script exits without emitting a `PASS|FAIL|INCONCLUSIVE|ERROR` result line (preventing raw Bash exit `2` syntax/usage errors from masking crashes as `INCONCLUSIVE`).

## Diagnostic Artifacts and CI Integration

When `FIELD_ARTIFACTS_DIR` is set (automatically set by `run_all.sh`, `.github/workflows/field-regressions.yml`, and `scripts/run_release_field_regressions.py`), every case captures:

- Suite-level: `results.tsv` and `summary.json` (overall status, counts, timings, embedded per-case `meta.json`).
- Per-case (`<case_id>/`): `meta.json`, `postgres.log`, `pg_settings.txt`, `stream_tables.csv`, `refresh_history.csv`, `scheduler_jobs.csv`, `worker_pool_status.csv`, `pg_stat_activity.csv`, `pg_locks.csv`, `pg_stat_statements.csv`, `correctness.txt`, and `runner.stderr.log`.

Automation:
- **`.github/workflows/field-regressions.yml`**: Runs nightly at `06:00 UTC` and on `workflow_dispatch` / `workflow_call` (builds the pgrx package once, packages into E2E image per matrix runner, runs all 6 variants with `ubuntu-latest`, uploads per-case diagnostic bundles even on failure, and writes a Markdown summary). PRs modifying `tests/repro/field-regressions/**` run only `bash -n`, `shellcheck -x`, and `scripts/test_field_regressions.py` under `contents: read` (never `pull_request_target` on fork code).
- **`.github/workflows/release.yml`**: Invokes `scripts/run_release_field_regressions.py` inside `qualification-field-regressions` against `pg_trickle_release_candidate:local`, enforcing release evidence rules in `scripts/release_evidence.py` and `scripts/v0_109_0_release_gate.py`.

## Adding Future Field Regressions

1. Name scripts `<issue>-<short-slug>.sh` in `tests/repro/field-regressions/`; start with `cd "$(dirname "$0")"` followed by `source ./common.sh` on a separate line so Bash applies the harness's error handling to the rest of the script.
2. Bypass `/docker-entrypoint-initdb.d` expectations via `start_pg` (which creates the extension explicitly, polls `pg_isready`, waits for the `pg_trickle scheduler` background worker, and traps `SIGINT`/`SIGTERM`).
3. Verify prerequisites and preconditions explicitly (`wait_for_sql`, background session lock/snapshot checks, error files on background workers) and return `INCONCLUSIVE` if the test window wasn't established.
4. Use `bidir_except_all` for full exact correctness checks and assert no unexpected `FULL`/`REINITIALIZE` fallback concealed missing differential deltas.
5. Register new cases/variants in `run_all.sh`, `.github/workflows/field-regressions.yml`, and `scripts/run_release_field_regressions.py`.
6. Validate before pushing: `bash -n -- tests/repro/field-regressions/*.sh`, `(cd tests/repro/field-regressions && shellcheck -x -- ./*.sh)`, and `PYTHONPATH=scripts python3 -m unittest test_field_regressions`.

## Triage Playbook for `FAIL` / `INCONCLUSIVE`

- **`FAIL`**: Check `<case_id>/correctness.txt` and `refresh_history.csv` first to see whether data diverged (`EXCEPT ALL != 0`), `FULL` fallback fired (`post_init_full > 0`), bounded materialization regressed (`temp_bound_copies > 0`), or latency/freshness missed SLA (`postgres.log` + `pg_stat_activity.csv` + `scheduler_jobs.csv`).
- **`INCONCLUSIVE`**: Usually indicates insufficient workload duration on fast hardware (`1565`: raise `N` so `sa` delete takes `>= 20s`), inactive background feeder (`feeder.err`), missing `bounded_sources_staged` telemetry, or background lock/snapshot setup timeout (`pg_locks.csv`). In CI and release qualification, `INCONCLUSIVE` is never treated as a pass.

## Historical Contributor Measurements (Original PR #1573)

The following measurements were originally recorded by `@mmayr-kienbacher` on an 8-core VM,
Docker 27, with `pg_trickle` built via `cargo pgrx package` into `postgres:18.7`. A dash (`–`)
means not run. Preserved verbatim for historical regression comparison:

| Script | 0.108.3 | `main` 05fd0f1 | `main` 3732349 | `main` 0241d8e |
|---|---|---|---|---|
| 1488 | FAIL: s1 +6 000, g +1 000 | – | PASS: s1 +6 000, g +6 000 | PASS: s1 +6 000, g +6 000 |
| 1552 | – | FAIL: 10 bounded-source copies; g median 8.8 s, s1 68 ms | PASS: no copies; g median 1.6 s, s1 64 ms | PASS: no copies; g median 1.6 s, s1 60 ms |
| 1565 | – | – | FAIL: long refresh 98 s, st refreshed 0 times, longest gap 114 s | PASS: long refresh 89 s, st refreshed 15 times, longest gap 7 s |
| 1486 holdback | FAIL: none 1 s, reader 92 s, writer 92 s | – | PASS: none 1 s, reader 4-5 s, writer 4-5 s | PASS: none 1 s, reader 5 s, writer 4 s |

The #1488 failure is a wrong result (lost rows). The others are about cost (#1552: in both
runs s1 and g matched their defining queries) and latency (#1565, holdback).

## Hardened Suite Validation (`pg_trickle` 0.109.0 / `main` Integration)

Executed independently on macOS Docker Desktop (`linux/amd64`, 10 vCPU, ~7.7 GiB VM memory) using the hardened scripts in this directory:

| Case / Variant | Image | Outcome | Key Observed Metrics |
|---|---|---|---|
| `1488-on` | `pg_trickle_e2e:latest` (`0.109.0`) | `PASS` (0) | `s1 +6000 (diff=0)`, `g +6000 (diff=0)`, `fused_jobs=6`, `post_init_full=0`, `g DIFFERENTIAL:5 NO_DATA:1` |
| `1488-off` (control) | `pg_trickle_e2e:latest` (`0.109.0`) | `PASS` (0) | `s1 +6000 (diff=0)`, `g +6000 (diff=0)`, `fused_jobs=0`, `post_init_full=0`, `g DIFFERENTIAL:5` |
| `1552-sum` (`G_AGG=sum`, `V_TYPE=numeric`) | `pg_trickle_e2e:latest` (`0.109.0`) | `PASS` (0) | `d_s1=0`, `d_g=0`, `temp_bound_copies=0`, `record_send_copies=0`, `staged_max=1`, `g DIFFERENTIAL n=6 median=2646ms` |
| `1552-max` (`G_AGG=max`, `V_TYPE=numeric`) | `pg_trickle_e2e:latest` (`0.109.0`) | `PASS` (0) | `d_s1=0`, `d_g=0`, `temp_bound_copies=0`, `record_send_copies=0`, `staged_max=1`, `g DIFFERENTIAL n=7 median=4080ms` |
| `1565-adaptive-off` (`ADAPTIVE_WORKERS=off`) | `pg_trickle_e2e:latest` (`0.109.0`) | `PASS` (0) | `sa 76s`, `feeder batches=14`, `st diff refreshes=13`, `longest gap 6s`, `max freshness lag 6s`, `diff=(sa:0 ga:0 st:0)` |
| `1565-adaptive-on` (`ADAPTIVE_WORKERS=on`) | `pg_trickle_e2e:latest` (`0.109.0`) | `PASS` (0) | `sa 77s`, `feeder batches=14`, `st diff refreshes=13`, `longest gap 9s`, `max freshness lag 7s`, `diff=(sa:0 ga:0 st:0)` |
| `1486-holdback` | `pg_trickle_e2e:latest` (`0.109.0`) | `PASS` (0) | `none=5s`, `reader=4s`, `writer=2s` (all sessions confirmed active), `commit_leak=0`, `rb_leak=0`, `rb_phantom=0`, `diff=0` |

### Historical Negative Controls (Hardened Scripts vs. Affected Versions)

| Case / Variant | Image | Outcome | Key Observed Regression Metrics |
|---|---|---|---|
| `1488-on` (negative control) | `pg_trickle_e2e:v0108-3` (`0.108.3`) | `FAIL` (1) | `s1 +6000 (diff=0)`, `g +1000 (diff=8)`, `fused_jobs=9`, `post_init_full=0`; silent loss caught via `EXCEPT ALL` |
| `1552-sum` (negative control) | `pg_trickle_e2e:main-05fd0f1` (`05fd0f1`) | `FAIL` (1) | `d_s1=0`, `d_g=0`, `temp_bound_copies=12`, `record_send_copies=13`, `g DIFFERENTIAL n=7 median=9959ms` (limit prohibited temp copies) |
| `1565-adaptive-off` (negative control) | `pg_trickle_e2e:pre-1572` (`0.109.0`) | `FAIL` (1) | `sa 75s`, `feeder batches=14`, `st diff refreshes=0`, `longest gap 81s`, `max freshness lag 75s` (limit 30 s) |
| `1486-holdback` (negative control) | `pg_trickle_e2e:v0108-3` (`0.108.3`) | `FAIL` (1) | `none=5s(active=yes)`, `reader=93s(active=no)`, `writer=92s(active=no)` (limit 30 s) |

Note on `1552-sum`: with `V_TYPE=numeric`, PostgreSQL allows non-finite `numeric` values (`'NaN'`/`'Infinity'`), so `pg_trickle` legitimately keeps lazy bounded-source view metadata attached (`bounded_sources_staged=1`, zero `CREATE TEMP TABLE __pgt_bound_*` copies). Compile-time zero bounded staging (`bounded_sources_staged=0`) applies to exact integers and is also exercised by `test_issue_1552_fused_union_all_integer_sum_skips_bounded_staging` in `tests/e2e_differential_bound_tests.rs`.

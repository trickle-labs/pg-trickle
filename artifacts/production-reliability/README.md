# Production reliability evidence

## Revisions and environment

- Work window: 2026-12-28 07:57:59 UTC through 2026-12-29 07:57:59 UTC.
- Baseline: `c7a1204945196d6c045fe6d9ce889c61f0819753` (`origin/main` at start).
- Code candidate: `f617e50c31943453a1aa86ec412f2cf4a37de306` on
  `codex/prod-reliability-differential`.
- Host: Darwin arm64, 10 CPUs, 32 GiB RAM. E2E images ran as Linux/amd64 on
  PostgreSQL 18.7. Benchmark containers were limited to 2 CPUs and 2 GiB.
- Supported installation contract: PostgreSQL 18.x for release artifacts;
  source builds require Rust 1.85+ and pgrx 0.18.x. The installed-extension
  checks used PostgreSQL 18.7, with TimescaleDB 2.32.3 where applicable. No
  production GUC or default was changed; the replay used normal extension
  defaults.
- Baseline image: `pg_trickle_e2e:prod-reliability-c7a1204`, image ID
  `sha256:f21cff146e6a492a7b2ec89b1fc73bd68dbc876f5ffe56a776386ce0ca2ada82`.
- Candidate image: `pg_trickle_e2e:prod-reliability-f617e50`, image ID
  `sha256:a468c5088f32056b71393d90205544d934f3ca7b0f7c92a94af053498c057fe2`,
  labeled with revision `f617e50`.
- Retention-test image: `pg_trickle_e2e:prod-reliability-unsafe-f617e50`, image
  ID `sha256:f95682b770bfe230e9f7f966385e21dde3f3eebcfce944d1c51a1bb2d632a170`,
  built with the test-only `e2e-unsafe-test-hooks` feature.
- TimescaleDB image: `pg_trickle_e2e_timescaledb:prod-reliability-c7a1204-2.32.3`,
  image ID `sha256:3cc4a92c14fc4bc46a09483435bc1d80117a464658d13d48fc9ab79c5426b6bd`,
  layered on the baseline image and TimescaleDB 2.32.3 pinned by digest
  `sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067`.
- Both installed `pg_trickle.so` files had SHA-256
  `edf637c3e9ebb3ce4ee9366597b0c9aed357d71ec994fb86292d2cb6987cc605`.
  The candidate changed tests and shell tooling, not the extension runtime.

## Seeded differential replay

The permanent test uses seed `0x50542026` (`1347690534`). Two differential
stream tables consume the same joined input at `1s` and `24h` schedules. A
downstream aggregate consumes the fast stream. The replay includes duplicate
join rows, NULLs, group moves, deletes, a savepoint rollback, and a writer held
behind oneshot barriers while refreshes inspect committed state. Seven named
boundaries are checked with the symmetric `EXCEPT ALL` oracle; the slow stream
is compared to a saved reference from its own committed boundary. Refresh
history, CDC rows, pending work, and consumer frontiers are also checked. A
missing-row injection is detected as two missing rows.

The one-command local replay is:

```sh
just dvm-reliability-replay
```

The candidate-bound run used:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:prod-reliability-f617e50 \
PGT_RELEASE_CANDIDATE_COMMIT=f617e50c31943453a1aa86ec412f2cf4a37de306 \
./scripts/run_e2e_tests.sh --test e2e_dvm_corpus_tests \
  test_dvm_seeded_multi_consumer_savepoint_and_concurrent_writer \
  --retries 0 --test-threads 1 --no-fail-fast
```

The saved seed, operation sequence, boundaries, image tag, candidate SHA, and
negative-control result are in
[`seed-50542026.json`](../dvm-fuzz/production-reliability/seed-50542026.json).

## Priority-ranked findings and current-main reconciliation

Priorities use potential user data impact, recurrence, operating cost, and
evidence strength.

1. **Published quickstart image failure (highest observed user risk).** The
   exact GHCR `latest` digest returns `ERROR` for the documented background
   aggregate refresh and leaves eight stale rows. This is strong evidence for
   that image. The v0.110.0 release record identifies `e8ca5818536b8e9de1c01625ba126c7cdf77432d`
   as its qualified runtime candidate, and a rebuild from that source also
   fails the new scheduler regression. Its rebuilt library hash differs from
   the published image's hash (`bb518c…` vs `7655a1…`), so this does not prove
   the digest's source revision. History from that release candidate to current
   main contains fixes for grouped delta aliases (`75edb67f`) and preserving
   grouped window inputs through aliases and rescans (`d053ad64`); the current
   source passes the same regression. Those changes match the failure area but
   still do not bind the image to source. Next experiment: obtain its build
   attestation or exact release build package and bind the image digest to a
   source revision. No release image changed.
2. **Incremental result divergence (highest potential integrity impact).** No
   wrong result was observed. The seeded replay adds a strong repeatable
   control across lagging consumers; the negative control detects two missing
   bag rows.
3. **Bash 3 harness false-success path (confirmed and fixed).** The script suite
   showed that an unset `BASHPID` could make the field-regression trap return
   success. The current script suite passes 656 tests with one skip (657 total).
4. **Refresh and ingest cost (no demonstrated improvement).** Three runs used
   byte-identical extension libraries and showed no stable cost change. Next
   experiment: a larger interleaved run on quiet, equivalent native hardware.

Main advanced from the task start baseline `c7a1204` to
`ef518822b6313c31aec99a5aa39342c96e3cac5a` during this work. That commit
changes TimescaleDB descendant-topology capture recovery. Task head
`87fefa427ca74f6737be9e356d4aa5aafdd74251` merged cleanly with it in a
disposable local clone as `2b724f54fd64562c405c8dd13ee0c9610eb35688`
(parents: task head, then updated main). The TimescaleDB topology test below
passed against that integrated tree.

The final task branch merged fetched main `ef518822b6313c31aec99a5aa39342c96e3cac5a`
into task head `5fbba5dac9a9a7218ad51f60a5762fc9ddbdb101` as
`e038088564406e909d20f39f486872f068e2169e`. This is the exact current PR
source candidate and it includes the updated main base. The evidence-only
follow-up commit changes no source or test code.

The integrated tree was built from PostgreSQL 18.7 with arm64 builder
`pg_trickle_builder:boundary-6c31e74`
(`sha256:eb948039895f6ba90e23c9e1594f191c55abf3433939d327820ad7dec9f156dc`).
Base image `pg_trickle_e2e:prod-reliability-integrated-arm64-2b724f`:
`sha256:64903495d953a1c20b4638544f76f413304a5a18eaa691a18b70fa97d83bcc06`.
Pinned TimescaleDB 2.32.3 arm64 source image:
`sha256:3ba84f95562b584f5df0ae07f0a88b7161dcf4b16e9114fd05473976a7a2e5d0`.
Integrated Timescale image:
`sha256:0234a9b1f7ffbfe41fbf26114127ffc847ac6e799366fa2a1fb091496d3dd937`.

The seeded replay passed on the integrated tree (1 passed, 18 filtered):

```sh
PATH=/private/tmp/pgtrickle-python312:$PATH \
DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock \
DOCKER_DEFAULT_PLATFORM=linux/arm64 \
PGS_E2E_IMAGE=pg_trickle_e2e:prod-reliability-integrated-arm64-2b724f \
./scripts/run_e2e_tests.sh --test e2e_dvm_corpus_tests \
  test_dvm_seeded_multi_consumer_savepoint_and_concurrent_writer \
  --retries 0 --test-threads 1 --no-fail-fast
```

The TimescaleDB topology test passed on that integrated source (1 passed, 18
filtered):

```sh
PATH=/private/tmp/pgtrickle-python312:$PATH \
DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock \
DOCKER_DEFAULT_PLATFORM=linux/arm64 \
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:prod-reliability-integrated-2b724f-2.32.3 \
TIMESCALEDB_EXPECTED_VERSION=2.32.3 \
./scripts/run_e2e_tests.sh --test e2e_timescaledb_tests \
  test_timescaledb_repro_1656_auto_row_cdc_rebuild_columnstore_and_heap_control \
  --run-ignored only --retries 0 --test-threads 1 --no-fail-fast
```

First attempts exposed setup issues: an amd64 builder was rejected before any
test ran; a missing Docker Desktop socket made Testcontainers try a registry
pull; and the first recipe draft expanded shell dollars incorrectly. The task
recipe now reads the active Docker context, sets the platform, and records the
candidate head. On the final merged PR candidate, the exact invocation
`just dvm-reliability-replay` passed 1 test with 18 filtered and no environment
overrides. The seed JSON records candidate `e038088564406e909d20f39f486872f068e2169e`.
The installed image was `pg_trickle_e2e:latest`, ID
`sha256:bb8df19be2acd1f40eede51b6bb99d739e35e1e1fe32adbdb4c11c8d8882464b`,
`linux/amd64`, PostgreSQL 18.7, extension 0.111.0, and library SHA-256
`75b819d9454b7f9866601e0c54677516008ddae7bf7b25991f34d127875190da`. The
integrated-base TimescaleDB topology run above used an explicit arm64 platform.

The TimescaleDB topology recovery case was rerun on the final merged candidate
with the pinned `timescaledb-pg18.7-2.32.3` build and passed 1 test with 18
filtered. The installed image `pg_trickle_e2e_timescaledb:2.32.3` has ID
`sha256:78049ac1382760d1d2b66ad5106f43b12b731f626bca2e92f49569669c6d1f4a`
(`linux/amd64`, PostgreSQL 18.7); its `pg_trickle.so` SHA-256 is
`75b819d9454b7f9866601e0c54677516008ddae7bf7b25991f34d127875190da`.
Replay it with:

```sh
DOCKER_HOST="$(docker context inspect --format='{{.Endpoints.docker.Host}}' "$(docker context show)")" \
DOCKER_DEFAULT_PLATFORM=linux/amd64 \
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:2.32.3 \
TIMESCALEDB_EXPECTED_VERSION=2.32.3 \
./scripts/run_e2e_tests.sh --test e2e_timescaledb_tests \
  test_timescaledb_repro_1656_auto_row_cdc_rebuild_columnstore_and_heap_control \
  --run-ignored only --retries 0 --test-threads 1 --no-fail-fast
```

## Clean installation and quickstart

The README playground command was run as an isolated Compose project. The
published `latest` image failed its background `top_products` refresh after the
documented insert (`column d2.product_name does not exist`); its status stayed
`ERROR`. The same seed and insert passed on the source-built candidate with its
background scheduler enabled, and the maintained result matched native SQL
with symmetric `EXCEPT ALL` (`0 missing`, `0 extra`). The trusted baseline image
also passed the manual differential refresh and comparison. Details, image
digests, and the first raw failure lines are in
[`INSTALL_SMOKE.md`](INSTALL_SMOKE.md). The immutable published-image scheduler
failure's relevant output and replay metadata are in
[`published-scheduler-failure.log`](quickstart/published-scheduler-failure.log).

## Validation results

| Check | Result |
| --- | --- |
| `just fmt` | Passed |
| Local `just lint` with Python 3.12.14 on `PATH` | Exit 0; five unused-parameter warnings came from PostgreSQL headers through pgrx's C shim, so the local zero-warning criterion is not claimed |
| Hosted `Lint (fmt + clippy)` on the evidence commit | Passed; workflow runs `cargo clippy --all-targets --features pg18 -- -D warnings` |
| `just test-unit` | 2,871 passed |
| `just test-dvm` | Exit 0; 100 synthetic-buffer component tests passed and all 11 execution-backed DVM targets completed |
| `python3 -m unittest discover -s scripts -p 'test_*.py'` | 656 passed, 1 skipped, 0 failed (657 total) on the merged candidate |
| `python3 scripts/ci_pr_suite.py --list` | Passed; seeded replay and scheduler regression are full-only, manual quickstart regression is light-only in PostgreSQL 18 coverage |
| Seeded differential replay | 1 passed, 18 other cases filtered |
| Quickstart grouped-join/window regression on stock PostgreSQL 18.6 | 1 passed, 10 other cases filtered |
| Quickstart scheduler grouped-join/window regression on source-built PostgreSQL 18.7 | 1 passed, 20 other cases filtered; two scheduled DIFFERENTIAL refreshes, no full fallback |
| Quickstart update on source-built PostgreSQL 18.7 image with scheduler | `top_products` ACTIVE; DIFFERENTIAL `+4 -0`; symmetric native comparison `0 missing`, `0 extra` |
| Existing DVM corpus checks | 2 passed; semantic-boundary case exercised 34 scenarios |
| Pending-change restart checks | 2 passed |
| Upgrade with pending deltas | 2 passed with `--run-ignored only` |
| Dump/restore target | 7 passed |
| TimescaleDB chunk rollover and compressed-columnstore CDC | 2 passed on TimescaleDB 2.32.3 |
| Independent pre-removal retention reference | 1 passed with `e2e-unsafe-test-hooks` enabled |

The complete script suite and unit suite were rerun after the quickstart
regression and main reconciliation. The host-execution script suite passed 656
tests with one skip (657 total); `just test-unit` passed all 2,871 tests. Their first sandboxed
attempts were restricted by the environment: the script suite hit denied `ps`
and `/dev/fd` operations (five failures and one error), and five
`metrics_server` unit tests could not bind local sockets (2,866 passed). Both
reruns passed with host execution. The first light-E2E attempt also stopped
before executing the test because default Python 3.9 cannot parse the schema
generator's 3.10 union syntax; the successful run used Python 3.12.14.

The script suite first exposed a real portability bug: macOS Bash 3.2 has no
`BASHPID`. Under `set -u`, the shared field-regression error trap aborted and
returned success after a failed command. The trap now uses Bash 3's
`BASH_SUBSHELL`; the existing `test_sql_error_propagates_as_error_3` regression
passes in isolation and in the full 657-test script suite. The SECURITY DEFINER
scanner was also changed from Bash 4 `mapfile` to a Bash 3-compatible read loop;
the lint scan still checks 135 locations and reports zero policy errors.

The repository's default `python3` is 3.9.6, below the syntax used by its test
schema generator. Required Python and lint checks were run with Python 3.12.14
at `/Users/grove/.local/bin/python3.12`.

The independent retention-history check was run with:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:prod-reliability-unsafe-f617e50 \
./scripts/run_e2e_tests.sh --test e2e_partition_tests \
  --features e2e-unsafe-test-hooks \
  test_retention_prepare_drains_writer_before_choosing_cdc_cut \
  --retries 0 --test-threads 1 --no-fail-fast
```

The two optional TimescaleDB checks each ran with `--run-ignored only`,
`--retries 0`, `--test-threads 1`, and `--no-fail-fast`:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:prod-reliability-c7a1204-2.32.3 \
./scripts/run_e2e_tests.sh --test e2e_timescaledb_tests \
  test_timescaledb_chunk_rollover_differential_vs_uncertain_recovery \
  --run-ignored only --retries 0 --test-threads 1 --no-fail-fast

PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:prod-reliability-c7a1204-2.32.3 \
./scripts/run_e2e_tests.sh --test e2e_timescaledb_tests \
  test_timescaledb_repro_1656_auto_row_cdc_rebuild_columnstore_and_heap_control \
  --run-ignored only --retries 0 --test-threads 1 --no-fail-fast
```

## Cost comparison

The existing [`consumer-boundaries` workload](../../benchmarks/consumer-boundaries/README.md)
was run three times per image, serially, with 1,000 committed 100-row inserts,
1,000 fast differential refreshes, and slow-consumer catch-up every fifth
batch. Each run checks refresh routing and exact final results. The reported
latencies below are the median of the three per-run discrete p50 or p95 values.
Scheduler CPU is user plus system time sampled over about 10 seconds. Buffer
size and pending-image count were sampled after each fast refresh and before
slow catch-up.

| Measurement | Baseline | Candidate |
| --- | ---: | ---: |
| Ingest p50 / p95 (ms) | 0.962 / 1.190 | 0.860 / 1.085 |
| Fast refresh p50 / p95 (ms) | 40.545 / 45.793 | 36.145 / 42.091 |
| Idle scheduler CPU (ms in about 10 s) | 150 | 150 |
| Buffer bytes, sampled min / peak | 65,536 / 15,253,504 | 65,536 / 15,253,504 |
| Peak pending images | 500 | 500 |

These runs compare the start baseline with the task candidate before main
advanced; they do not measure the TimescaleDB runtime changes from main that
are now included in the final merged source candidate. No performance run was
made on the final integrated candidate.

The per-run values vary materially: baseline refresh p95 was 40.987, 60.144,
and 45.793 ms; candidate was 38.692, 55.946, and 42.091 ms. Since the extension
binaries are byte-identical, these timing differences are host noise, not a
candidate runtime improvement. The raw per-batch stdout and stderr for all six
runs are retained in [`benchmarks/`](benchmarks/), with verbose logs compressed
using gzip.

Each 1,000-batch run used the same command shape; the image tag and `N` were
replaced for each of three samples:

```sh
bash benchmarks/consumer-boundaries/run.sh \
  pg_trickle_e2e:prod-reliability-c7a1204 1000 1000 \
  > artifacts/production-reliability/benchmarks/baseline-N.txt \
  2> artifacts/production-reliability/benchmarks/baseline-N.log

bash benchmarks/consumer-boundaries/run.sh \
  pg_trickle_e2e:prod-reliability-f617e50 1000 1000 \
  > artifacts/production-reliability/benchmarks/candidate-N.txt \
  2> artifacts/production-reliability/benchmarks/candidate-N.log
```

## Scope and remaining verification

This work adds a reusable E2E regression and fixes the Bash 3 harness bug; it
does not change the differential refresh implementation or its supported
defaults. The full E2E suite, `just test-dvm`, `just test-all`, S1 qualification,
and hosted CI were not run. The local performance series uses one host and
three runs per image; it is useful for a sanity comparison, not release-grade
performance qualification. A larger, interleaved run on a quiet native target
is the next performance experiment.

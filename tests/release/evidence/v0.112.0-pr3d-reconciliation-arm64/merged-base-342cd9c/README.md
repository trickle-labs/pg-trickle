# Merged-base ARM64 follow-up

This supplement records fixed-axis scaling and compression witnesses against
candidate `342cd9cd3e6536aa37de8d44ee80b2aba3fce95f`, based on
`e7de56cd217a73ac17321ad4ad9e91060db43b9d` (which includes merged PR #1883).
The measurements were taken before the evidence-only commit that adds this
directory. That commit does not change runtime code or test code.

## Runner and package identity

- Apple M1 Pro, macOS 27.2.1, native ARM64.
- Docker Desktop client/server 29.10.1, linux/arm64, 10 CPUs and 16 GiB.
- PostgreSQL 18.7, TimescaleDB 2.31.2, 2.32.1, and 2.32.3.
- `pg_trickle.so` SHA-256 in all four images:
  `ac4aa8041209c34b8892bfd2a4fddd5efcaf5ca53767575da16f706ef0a25aa9`.

| Local image | Image ID | Pinned source image |
|---|---|---|
| `pg_trickle_e2e:latest` | `sha256:b0987774f5368b0cb86cc3b24b45a8fee38759acb137632b5658d3452363bfd8` | PostgreSQL 18.7 base `sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f` |
| `pg_trickle_e2e_timescaledb:2.31.2` | `sha256:ec6f055f0e81657b2984f3380283bf4042fcab1c77e17310fb30da80456874e2` | `sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e` |
| `pg_trickle_e2e_timescaledb:2.32.1` | `sha256:c31253fc4b938a36d9aa081c688de628223f6579342f90641a9ec45cf75e86a2` | `sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2` |
| `pg_trickle_e2e_timescaledb:2.32.3` | `sha256:56e54bfb0a23dc764e317d73ccc88c00a9106a36dbf21bfedf09840e24ea8a52` | `sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067` |

Build commands:

```sh
DOCKER_DEFAULT_PLATFORM=linux/arm64 DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock ./tests/build_e2e_image.sh
DOCKER_DEFAULT_PLATFORM=linux/arm64 DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock ./tests/build_e2e_timescaledb_image.sh timescaledb-pg18.7-2.31.2
DOCKER_DEFAULT_PLATFORM=linux/arm64 DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock ./tests/build_e2e_timescaledb_image.sh timescaledb-pg18.7-2.32.1
DOCKER_DEFAULT_PLATFORM=linux/arm64 DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock ./tests/build_e2e_timescaledb_image.sh timescaledb-pg18.7-2.32.3
```

The image source tree was clean at the measured candidate. The image build
uses the repository's pinned PostgreSQL and TimescaleDB base images. The
installed library digest above binds the extension bytes; these local
images are supplemental ARM64 evidence, while the hosted candidate-provenance
workflow separately binds AMD64 packages to workflow run and commit identity.

## Fixed-axis scaling

Each point kept 5,500 source rows and the same one-hour `time_bucket` sum.
Chunk count varied over 2, 10, and 30 at one consumer. Consumer count varied
over 2 and 4 at ten chunks. Each fresh container discarded one warmup per
consumer, then recorded five NO_DATA and five one-row DIFFERENTIAL samples per
consumer. Five fresh containers were run in each mode, with order
instrumented/plain, plain/instrumented, instrumented/plain,
plain/instrumented, instrumented/plain. The table pools those observations;
p95 is nearest-rank. Within-container samples are repeated observations, not
independent runner replicates.

| Point | Samples per mode | NO_DATA instrumented median / p95 ms | NO_DATA plain median / p95 ms | Differential instrumented median / p95 ms | Differential plain median / p95 ms | Per-container differential median range, instrumented / plain ms |
|---|---:|---:|---:|---:|---:|---:|
| 2 chunks / 1 consumer | 25 | 32.05 / 35.76 | 30.38 / 33.59 | 44.51 / 48.64 | 42.57 / 49.10 | 43.04–46.74 / 40.73–45.49 |
| 10 chunks / 1 consumer | 25 | 34.73 / 43.83 | 32.24 / 36.09 | 47.17 / 54.01 | 44.25 / 57.53 | 44.64–52.74 / 42.85–51.28 |
| 30 chunks / 1 consumer | 25 | 41.29 / 47.11 | 35.24 / 41.45 | 51.32 / 54.87 | 49.63 / 54.25 | 50.23–52.36 / 45.59–51.07 |
| 10 chunks / 2 consumers | 50 | 33.77 / 37.03 | 32.26 / 37.32 | 46.56 / 54.33 | 44.34 / 48.57 | 45.43–48.74 / 42.50–47.24 |
| 10 chunks / 4 consumers | 100 | 34.01 / 38.01 | 32.24 / 37.38 | 46.56 / 51.26 | 44.68 / 50.48 | 45.01–47.57 / 43.28–46.23 |

Instrumented medians were 1.5–6.1 ms higher for NO_DATA and 1.7–2.9 ms
higher for differential refresh. Per-container median ranges overlap at each
point, so the measured shift is a signal of instrumentation sensitivity, not
a precise causal overhead estimate. Instrumented containers load
`pg_stat_statements` and set `track = all`; its per-statement accounting is
part of that treatment. The post-refresh statistics queries run after the
refresh timer stops. Do not fold these instrumented medians into ordinary
runtime latency.

The plain differential medians rise from 42.57 ms at 2 chunks to 49.63 ms at
30 chunks; the increase is 7.06 ms over these bounded points. At ten chunks,
the per-consumer median is similar with two and four consumers (44.34 and
44.68 ms). These observations do not establish asymptotic behavior. The
largest individual differential sample was 75.54 ms in the plain four-
consumer point; its per-container median remained in the 43.28–46.23 ms
range. The raw files retain all samples and outliers.

Median filtered nested-query observations per refresh on the chunk axis:

| Phase / chunks | All calls / ms | Capture + trigger validation calls / ms | Classification calls / ms | Dependency/frontier calls / ms | Logical membership calls / ms | Relation identity calls / ms |
|---|---:|---:|---:|---:|---:|---:|
| NO_DATA / 2 | 92 / 4.010 | 5 / 1.366 | 14 / 0.541 | 35 / 1.517 | 1 / 0.184 | 30 / 0.342 |
| NO_DATA / 10 | 108 / 4.725 | 5 / 1.529 | 14 / 0.584 | 35 / 1.521 | 1 / 0.562 | 46 / 0.463 |
| NO_DATA / 30 | 148 / 6.546 | 5 / 1.798 | 14 / 0.598 | 35 / 1.549 | 1 / 1.736 | 86 / 0.792 |
| DIFFERENTIAL / 2 | 121 / 4.253 | 5 / 1.386 | 14 / 0.543 | 46 / 1.643 | 1 / 0.180 | 48 / 0.389 |
| DIFFERENTIAL / 10 | 137 / 4.907 | 5 / 1.469 | 14 / 0.588 | 46 / 1.671 | 1 / 0.564 | 64 / 0.534 |
| DIFFERENTIAL / 30 | 177 / 6.582 | 5 / 1.715 | 14 / 0.566 | 46 / 1.671 | 1 / 1.747 | 104 / 0.826 |

The instrumentation also identified separate capture-function validation
(five calls, about 0.075–0.080 ms per refresh) and trigger inventory (two
calls, about 0.002 ms). Relation-identity calls increase with chunk count;
logical membership remains one query but takes longer in the 30-chunk point.
At ten chunks, the filtered call counts stay at 108 for NO_DATA and 137 for
DIFFERENTIAL with two or four consumers. This query filter is a lower-bound
view, not a complete profile. Lock wait, lock hold, CPU, and memory were not
measured.

The four-consumer slow-consumer case held five committed one-row batches for
one consumer. Buffer rows after the fast consumer's successive refreshes were
`[2, 3, 4, 5, 6]`; after the lagging consumers caught up, the final observed
buffer count was six. This is a bounded observation, not a cleanup or
unbounded-backlog guarantee. All scaling refreshes stayed DIFFERENTIAL and
completed successfully.

Raw reports are in `scaling/r{1..5}-{instrumented,plain}.json.gz`. The
corrected zero-retry command template was:

```sh
DOCKER_DEFAULT_PLATFORM=linux/arm64 \
DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock \
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:2.32.3 \
PGT_TIMESCALEDB_SCALE_INSTRUMENT=<0-or-1> \
PGT_TIMESCALEDB_SCALE_PATH=<unique-json-path> \
scripts/run_e2e_tests.sh --test e2e_timescaledb_recovery_tests \
  test_timescaledb_topology_metadata_scales_with_chunks_and_consumers \
  --run-ignored all --retries 0 --no-fail-fast --no-capture
```

An initial repeat-loop attempt used a zsh scalar for the mode order and passed
`"0 1"` or `"1 0"` as one instrumentation value. Those extra instrumented-
only reports were excluded and retained under
`attempts/invalid-zsh-mode-expansion/`. The corrected array loop produced the
five valid alternating pairs above. All valid invocations passed on their
first attempt with zero nextest retries.

## Compression-triggered recovery

The current-head witness ran once on each declared TimescaleDB version with
zero retries. Each run observed two rowstore controls and two
`convert_to_columnstore` operations. Logical membership, ranges and creation
metadata, capture-function identity/body/attributes, trigger inventory,
pending CDC, consumer frontiers, and persisted topology were retained across
each physical conversion. Logical filenodes changed and compressed backing
relations appeared. Rowstore controls did not reinitialize. Each columnstore
conversion reinitialized both consumers with the existing generic stored-
definition-changed reason.

| TimescaleDB | Compression REINITIALIZE durations (ms) | Test result |
|---|---|---|
| 2.31.2 | 45.020, 44.857, 41.425, 43.557 | 1/1 passed |
| 2.32.1 | 44.629, 40.940, 42.547, 44.560 | 1/1 passed |
| 2.32.3 | 40.565, 44.675, 40.249, 39.715 | 1/1 passed |

The range is 39.715–45.020 ms for the twelve consumer recoveries (four per
TimescaleDB version). The filenode change is the isolated sequential metadata
difference associated with the existing recovery decision. Continuity under
concurrent DML, DDL, attachment, removal, or replacement remains unproved.
Disposition: retain
conservative recovery; no optimization was made.

Command template:

```sh
DOCKER_DEFAULT_PLATFORM=linux/arm64 \
DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock \
PGS_E2E_IMAGE=pg_trickle_e2e_timescaledb:<2.31.2|2.32.1|2.32.3> \
scripts/run_e2e_tests.sh --test e2e_timescaledb_tests \
  test_timescaledb_columnstore_policy_and_conversion_distinguishes_continuity \
  --run-ignored all --retries 0 --no-fail-fast --no-capture
```

Full test output with before/after snapshots is retained in
`compression/timescaledb-{2.31.2,2.32.1,2.32.3}.log.gz`.

## Limits

This supplement is current-head ARM64 installed-extension evidence, not
final v0.112.0 package qualification. It does not separate metadata query
time from lock wait/hold, nor does it prove a safe way to bypass recovery.
The new base's PR #1883 runtime changes are retention-specific and do not
change the ordinary refresh path. No PR 3D runtime or SQL change was made.

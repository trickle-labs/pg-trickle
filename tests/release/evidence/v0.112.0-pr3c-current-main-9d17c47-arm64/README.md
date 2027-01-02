# PR 3C current-main ARM64 development-package Tier B evidence

This evidence qualifies integrated candidate
`9d17c47bb59aa36bd15618081583b9abff0d009e`. It is the PR 3C branch merged
with current `main` at `9421b2fd8fff5572fc5ff7aad6a98848343842f9`. The package
is a development package, not the frozen v0.112.0 release package.

## Package identity

- Source commit: `9d17c47bb59aa36bd15618081583b9abff0d009e`.
- Platform: `linux/arm64`; PostgreSQL 18.7; release profile; `pg18` feature;
  no instrumentation; package extension version 0.111.0.
- Package payload SHA-256:
  `1d7c0c1c925d43b971eafd08f08a1e4a67f08a3835041d9e6f52ba64e09569a7`.
- Installed `pg_trickle.so` SHA-256:
  `917e8838754b93c51452f089b58242a650a40b42bab70e109ae1d264b50fcfce`.
- Task-owned builder tag: `pg_trickle_builder:pr3c-9d17c47-arm64`;
  image ID: `sha256:a1470bcccf7ef1b0cb0ba87ff48fb22e9a8daba55191925f270e6c95b98de3b8`.
- The complete package manifest is in
  [`candidate-provenance.json`](candidate-provenance.json).

The package was built with:

```sh
BUILDER_IMAGE=pg_trickle_builder:pr3c-9d17c47-arm64 \
DOCKER_PLATFORM=linux/arm64 PGT_RELEASE_MACHINE_FORMAT=1 \
bash scripts/run_light_e2e_tests.sh --package-in-builder --package-only
```

The provenance check required commit `9d17c47bb59aa36bd15618081583b9abff0d009e`,
platform `linux/arm64`, PostgreSQL major 18, release profile, no
instrumentation, and the `pg18` feature; it forbade `e2e-unsafe-test-hooks`
and `pg_test`.

## Installed-extension matrix

Each configuration ran the complete Tier B selection with zero retries. The
task-owned image tags avoid changing the shared E2E tags. Each raw
`qualification.json` records the pinned upstream image, built image ID,
package identity, installed-file hashes, exact selected and observed cases,
installation attestation, refresh and lifecycle evidence, and report counts.
The raw logs, policy evidence, performance smoke output, and SQL artifacts are
beside each report.

| PostgreSQL | TimescaleDB | Task-owned image ID | Required cases | Failed | Skipped | Retries | Exclusions |
|---|---|---|---:|---:|---:|---:|---:|
| 18.7 | 2.31.2 | `sha256:6326b540b2d30f5451b2f3058b4c2383dcb5a5c7897c4985bd5cfe356b59579c` | 35/35 | 0 | 0 | 0 | 0 |
| 18.7 | 2.32.1 | `sha256:696b35672f8328297bb54406bec3d2ad72db1bc40f2d3410b16b812b110f4fbe` | 35/35 | 0 | 0 | 0 | 0 |
| 18.7 | 2.32.3 | `sha256:0570a1d1bcd85e4e7c3fcc87a7a2952526dc688406bff7d6f7670c33c23f03f2` | 35/35 | 0 | 0 | 0 | 0 |
| 18.7 | absent | `sha256:5526b678c212900c0ab8778685d581e6d3ac666aef9ddd654cca2a0a2aba2604` | 6/6 | 0 | 0 | 0 | 0 |

The three TimescaleDB reports contain 35 successful required cases each,
including all six PR 3C composition tests. The native PostgreSQL report
contains six successful controls. Across this ARM64 matrix, 111/111 required
cases passed. No required case failed, skipped, retried, or was excluded.

## Commands and raw reports

The task-owned matrix used for these invocations is
[`task-owned-matrix.json`](task-owned-matrix.json). It preserves the checked-in
configuration and pinned base image digests while assigning unique image tags.
For each row, the command was:

```sh
PGT_RELEASE_MACHINE_FORMAT=1 \
PGT_RELEASE_CANDIDATE_COMMIT=9d17c47bb59aa36bd15618081583b9abff0d009e \
PGT_EXTENSION_DIR=target/light-e2e/pg_trickle-pg18 \
PGS_E2E_IMAGE=pg_trickle_e2e:pr3c-9d17c47-arm64-<native-or-ts-version> \
DOCKER_PLATFORM=linux/arm64 \
python3 scripts/run_release_timescaledb_suite.py \
  --matrix /private/tmp/pr3c-9d17c47-arm64-matrix.json \
  --configuration-id <configuration-id> \
  --report-dir /private/tmp/pr3c-9d17c47-arm64-reports
```

The exact configuration IDs are `timescaledb-pg18.7-2.31.2`,
`timescaledb-pg18.7-2.32.1`, `timescaledb-pg18.7-2.32.3`, and
`postgres-pg18.7-no-timescaledb`. All four `qualification.json` files and
their raw output are retained in this directory.

## Earlier local script-suite attempt

The first current-main run of `python3 -m unittest discover -s scripts -p
'test_*.py'` under the sandbox ended with 5 failures and 1 error. The failures
were caused by sandbox denial of `ps` and `/dev/fd` subprocess access in
`test_exploratory_rag_pair.py` and `test_field_regressions.py`; benchmark and
subscription harness fault-injection cases also emitted their expected
failure-path diagnostics. The unchanged suite was rerun with host subprocess
access and passed all 657 tests with one existing skip. The sandbox attempt's
complete console output was not redirected to a separate file; the failure
names and permission errors were captured in the qualification session.

## Scope boundary

These results bind only to the development package and ARM64 images above.
The current-main AMD64 rerun is a separate pending qualification. PR 3B's
general restore and upgrade matrix remains owned by PR #1884 and is not closed
by this report. Stage B1 may use these aligned and non-aligned source-removal,
late-historical-data, multiple-consumer, and downstream results; this is not
Stage B2 activation evidence. Public hypertable TRIM, RETAIN, automatic
delete-with-source, and managed source removal remain disabled.

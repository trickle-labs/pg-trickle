# PR 3C current-main ARM64 Tier B evidence

This run qualifies integrated candidate
`8281a6c4906fbc68a7415896a5296bf1f01d5038` on current main
`9421b2fd8fff5572fc5ff7aad6a98848343842f9`. Commit `8281a6c` makes a
test-only assertion correction for a valid append-only differential fast
path; the runtime package payload is unchanged from the preceding integrated
candidate. The package is a development package, not the frozen v0.112.0
release package.

## Package identity

- Platform: Linux ARM64, PostgreSQL 18.7, release profile, `pg18` feature,
  no instrumentation; installed extension version 0.111.0.
- Candidate archive SHA-256:
  `05937216e0031234475b98bc38fc5479ac82d02a4b722fa125038cd9979b4b2e`.
- Package payload SHA-256:
  `1d7c0c1c925d43b971eafd08f08a1e4a67f08a3835041d9e6f52ba64e09569a7`.
- Installed `pg_trickle.so` SHA-256:
  `917e8838754b93c51452f089b58242a650a40b42bab70e109ae1d264b50fcfce`.
- Builder tag: `pg_trickle_builder:pr3c-8281a6c-arm64`; image ID
  `sha256:a1470bcccf7ef1b0cb0ba87ff48fb22e9a8daba55191925f270e6c95b98de3b8`.
- Task-owned runtime-base image ID:
  `sha256:d6b0d37f553abd3925e9ead72e586cbbf8e04dbb20e8d8e76b7d82cf97e50924`.
- The complete package manifest is in
  [`candidate-provenance.json`](candidate-provenance.json); the package
  archive is retained as
  [`candidate-package-arm64-8281a6c.tar.gz`](candidate-package-arm64-8281a6c.tar.gz).

The package was built from the exact PR head with:

```sh
BUILDER_IMAGE=pg_trickle_builder:pr3c-8281a6c-arm64 \
DOCKER_PLATFORM=linux/arm64 PGT_RELEASE_MACHINE_FORMAT=1 \
bash scripts/run_light_e2e_tests.sh --package-in-builder --package-only
```

`scripts/candidate_provenance.py verify` required commit
`8281a6c4906fbc68a7415896a5296bf1f01d5038`, platform `linux/arm64`, PostgreSQL
18, release profile, no instrumentation, and `pg18`; it forbade
`e2e-unsafe-test-hooks` and `pg_test`.

The existing task builder image was copied to its new task-owned tag before
the package build:

```sh
docker tag pg_trickle_builder:pr3c-9d17c47-arm64 \
  pg_trickle_builder:pr3c-8281a6c-arm64
```

The native runtime and each TimescaleDB image were assembled with unique
task-owned tags. The checked-in matrix retains each pinned upstream digest.

```sh
docker build --platform linux/arm64 --target runtime-base \
  --build-arg POSTGRES_BASE_IMAGE=postgres:18.7-bookworm@sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f \
  -t pg_trickle_e2e:pr3c-8281a6c-arm64-runtime-base \
  -f tests/Dockerfile.e2e .

docker build --platform linux/arm64 \
  -t pg_trickle_e2e:pr3c-8281a6c-arm64-native \
  --build-arg RUNTIME_BASE_IMAGE=pg_trickle_e2e:pr3c-8281a6c-arm64-runtime-base \
  -f tests/Dockerfile.e2e-from-package target/light-e2e/pg_trickle-pg18

docker build --platform linux/arm64 \
  --build-arg TIMESCALEDB_IMAGE=timescale/timescaledb-ha:pg18.7-ts2.31.2@sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e \
  --build-arg PGS_E2E_BASE_IMAGE=pg_trickle_e2e:pr3c-8281a6c-arm64-native \
  -t pg_trickle_e2e_timescaledb:pr3c-8281a6c-arm64-2.31.2 \
  -f tests/Dockerfile.e2e-timescaledb .

docker build --platform linux/arm64 \
  --build-arg TIMESCALEDB_IMAGE=timescale/timescaledb-ha:pg18.7-ts2.32.1@sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2 \
  --build-arg PGS_E2E_BASE_IMAGE=pg_trickle_e2e:pr3c-8281a6c-arm64-native \
  -t pg_trickle_e2e_timescaledb:pr3c-8281a6c-arm64-2.32.1 \
  -f tests/Dockerfile.e2e-timescaledb .

docker build --platform linux/arm64 \
  --build-arg TIMESCALEDB_IMAGE=timescale/timescaledb-ha:pg18.7-ts2.32.3@sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067 \
  --build-arg PGS_E2E_BASE_IMAGE=pg_trickle_e2e:pr3c-8281a6c-arm64-native \
  -t pg_trickle_e2e_timescaledb:pr3c-8281a6c-arm64-2.32.3 \
  -f tests/Dockerfile.e2e-timescaledb .
```

## Installed-extension matrix

Every configuration executed the full Tier B selection with zero retries.
All 111 selected cases passed. There were no failed or skipped cases and no
exclusions. Each TimescaleDB configuration ran the six PR 3C composition
cases plus its applicable compatibility, SQL, lifecycle, recovery, and oracle
cases. All 20 lifecycle-capability dispositions qualified for each TimescaleDB
version. The native configuration ran six PostgreSQL controls.

| Configuration | Task-owned image ID | Upstream image digest | Result |
|---|---|---|---:|
| PostgreSQL 18.7, TimescaleDB 2.31.2 | `sha256:cf2487eb008ba7c166bf81ae32b12135497f36b1506a2638dc3e9dfc9f528414` | `sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e` | 35/35 |
| PostgreSQL 18.7, TimescaleDB 2.32.1 | `sha256:a614e0fcae31734d0081d216ac23468f8e63d5b215d141dad6df2c2299be7790` | `sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2` | 35/35 |
| PostgreSQL 18.7, TimescaleDB 2.32.3 | `sha256:b78810770b766088a14c98fcdf3ee0da2ca91a6ec143914fc7fe773940aef35b` | `sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067` | 35/35 |
| PostgreSQL 18.7, TimescaleDB absent | `sha256:6320e36767536df3aa77c75fb34ddcbff9b20d6bb8c1c0f074f9acfb61c4a799` | `sha256:ece55f7868da684e400f82f1030a050718adbdd65c23aa500c486f6e2950dc0f` | 6/6 |

The exact task-owned image tags and complete selected case sets are in
[`task-owned-matrix.json`](task-owned-matrix.json). Per-configuration
`qualification.json`, `installation.json`, execution logs, SQL artifacts,
policy evidence, and performance-smoke output are retained under
[`attempt-01-hosted-local-tier-b-8281a6c`](attempt-01-hosted-local-tier-b-8281a6c/).
Reports bind the case results to the source commit, archive and package
hashes, installed library hash, platform image digest, image ID, refresh
strategy, protected recovery and consumer-frontier evidence.

The exact matrix command was:

```sh
PGT_RELEASE_MACHINE_FORMAT=1 \
PGT_RELEASE_CANDIDATE_COMMIT=8281a6c4906fbc68a7415896a5296bf1f01d5038 \
PGT_EXTENSION_DIR=target/light-e2e/pg_trickle-pg18 \
PGT_RELEASE_CANDIDATE_ARCHIVE=tests/release/evidence/v0.112.0-pr3c-current-main-arm64/candidate-package-arm64-8281a6c.tar.gz \
PGS_E2E_IMAGE= DOCKER_PLATFORM=linux/arm64 \
python3 scripts/run_release_timescaledb_suite.py \
  --matrix tests/release/evidence/v0.112.0-pr3c-current-main-arm64/task-owned-matrix.json \
  --all --report-dir /private/tmp/pr3c-8281a6c-arm64-reports
```

## Scope and coordination boundary

This matrix confirms the PR 3C SQL/lifecycle composition cases against real
installed TimescaleDB images. The previously failed AMD64 attempt and its
assertion correction are retained separately in the
[AMD64 evidence directory](../v0.112.0-pr3c-current-main-amd64/README.md).
PR 3B (#1884) still owns its broader restore and upgrade matrix; this run does
not close that dependency. Stage B1 can reuse the exact bucket-aligned,
non-aligned, late-historical-data, multi-consumer, and downstream witnesses.
They exercise upstream autonomous source removal and protected recovery, not
public hypertable TRIM activation or Stage B2. Public hypertable TRIM, RETAIN,
automatic delete-with-source, and managed source removal remain disabled.

The extension's frozen v0.112.0 release-package qualification remains
outstanding.

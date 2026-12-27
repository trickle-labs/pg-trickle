# PR 3 exact-candidate Linux arm64 evidence summary

This summary records the zero-retry first attempt for source commit
`1c5075ef6485c159d53a0c83fdeb9a8f0a6021a8`, PostgreSQL 18.7, TimescaleDB
2.31.2 / 2.32.1 / 2.32.3, and stock PostgreSQL 18.7. It qualifies the
pre-release candidate source, not the final v0.112.0 package. The package
identified as pg_trickle 0.111.0.

## Package and image identity

- Package payload SHA-256:
  `1463560ad99caf7b92d0f8116dd587fc174b188d2c484fb6d6c6918ebd44af9a`
- Builder image `pg_trickle_builder:pg18`:
  `sha256:eb948039895f6ba90e23c9e1594f191c55abf3433939d327820ad7dec9f156dc`
- Runtime images came from the digest-pinned entries in
  `tests/release/timescaledb-compatibility-matrix.json`. Their Linux arm64
  base digests were `6249ba4115d00aaa9c21671e7f58991c7bc83435f391af197e628adb380335bf`
  (2.31.2), `ae7a4d07308978ee51ced221288d6644fe6193df1159059fb74f86af6b040a17`
  (2.32.1), `6707b596c7c1f8cd3bb8fad1871ba8234967b26fce9754ba1827bb05c03f403d`
  (2.32.3), and `34a90b5d3c95c75a8756202996ae03e73db36ddf9c477a41ddc363cb95327d5a`
  (native PostgreSQL).
- The runner verified the exact input package provenance before installing it.

## Read-only upgrade-script inventory

The already-built test-image layers use the pinned base-image digests above.
Their image IDs and direct TimescaleDB update-script files were inspected
without starting PostgreSQL or running an upgrade:

| Image tag | Image ID | Direct update assets observed |
|---|---|---|
| `pgt_pr3_1c5075:timescaledb-2.31.2` | `sha256:12ec410efa2e18abb744039f877a6f1f65abbd4e2cf27b0edfba86a57442c9b5` | No direct `2.31.2 -> 2.32.1/2.32.3` asset in this target image. |
| `pgt_pr3_1c5075:timescaledb-2.32.1` | `sha256:aa4e70949b4971dde5348d3d1b27d7072241e97c7ed4134a733fd5c0c18b7700` | `2.31.2 -> 2.32.1` |
| `pgt_pr3_1c5075:timescaledb-2.32.3` | `sha256:f40ab6794166b82237997820d8d4f7bae610748e4d8f9942792066c9f1ba08eb` | `2.31.2 -> 2.32.3`, `2.32.1 -> 2.32.3` |

The inspection command was `docker run --rm --platform linux/arm64 --pull=never
--entrypoint sh <image> -c 'find "$(pg_config --sharedir)/extension"
-maxdepth 1 -type f -name "timescaledb--*.sql" -print | sort'`. These files
prove only that direct script assets are packaged in the target images; they
do not prove an operational upgrade, supported topology/CDC continuity, or
pg_trickle upgrade ordering.

## First-attempt results

| Configuration | Passed | Failed | Skipped | Retry count | Result |
|---|---:|---:|---:|---:|---|
| TimescaleDB 2.31.2 | 23 | 1 | 0 | 0 | `test_timescaledb_scheduled_zero_dml_drop_detach_and_concurrency` failed after repeated PostgreSQL connection resets during startup. |
| TimescaleDB 2.32.1 | 23 | 1 | 0 | 0 | `test_timescaledb_sql_gapfill` failed after PostgreSQL startup when Testcontainers reported that host port 5432 was not exposed. |
| TimescaleDB 2.32.3 | 24 | 0 | 0 | 0 | Passed. |
| Native PostgreSQL | 6 | 0 | 0 | 0 | Passed. |

The first failures were infrastructure startup failures, not assertion
failures. They were not retried. The original runner JSON reports, execution
logs, and local `performance-smoke.json` files were written to a temporary
directory outside the repository. That directory is no longer present in the
current workspace, so this file is an evidence summary and does not replace
the missing raw arm64 artifacts.

The exact-package hosted Linux amd64 Tier B run passed all three TimescaleDB
versions (24/24 each) and native PostgreSQL (6/6), with zero retries, skips,
or exclusions. Its reports, raw performance samples, package, and logs remain
available in [workflow 52093272406](https://github.com/trickle-labs/pg-trickle/actions/runs/52093272406).

## Smoke measurements

Each local arm64 run used 5,500 rows, 11 logical chunks, and two consumers.
The runner reported zero ordinary rollover reinitializations, two conservative
post-compression reinitializations, zero maintenance FULL refreshes, fourteen
merge strategies, and change-buffer rows 1 / 2,009 / 1.

| TimescaleDB | Ingest rows/s | Total refresh ms | Median ms | p95 ms | Topology/frontier observation ms |
|---|---:|---:|---:|---:|---:|
| 2.31.2 | 14,194.546 | 934.055 | 57.150 | 86.977 | 122.845 |
| 2.32.1 | 16,146.198 | 825.878 | 50.918 | 58.087 | 112.932 |
| 2.32.3 | 14,173.618 | 989.420 | 58.808 | 82.230 | 128.830 |

These are single-run characterization samples. They do not establish a paired
baseline/candidate comparison, a performance budget, or causal attribution.

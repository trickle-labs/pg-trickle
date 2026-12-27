# PR #1871 reconciled ARM64 evidence

This record preserves the earlier reconciled candidate `866a4b157bcf13f202c5686910ee4e5d00b81bfb` and its installed-extension evidence. It is superseded for final PR #1871 Tier B qualification by the [f839255f evidence record](../v0.112.0-pr1871-f839255f/README.md). It remains development evidence, not exact v0.112.0 release qualification.

## Candidate and package provenance

- Reconciled base: `3d3fcb517db87c24a5d4a54f1da6a51d56de2b5a`.
- Runtime and E2E test source: `866a4b157bcf13f202c5686910ee4e5d00b81bfb`.
- Runner: macOS 27.2.1 / Darwin ARM64; PostgreSQL and TimescaleDB ran in
  Linux ARM64 containers.
- Builder: `pg_trickle_builder:pg18`, image
  `sha256:eb948039895f6ba90e23c9e1594f191c55abf3433939d327820ad7dec9f156dc`
  (`linux/arm64`). It reported PostgreSQL 18.7 and pgrx 0.18.0.
- Package version: pg_trickle `0.111.0`, feature `pg18`, release profile,
  instrumentation `none`.
- Complete package payload SHA-256:
  `13986daceba065a0aca4c0ef8e564de65822e6d97f9d52e77450d0cbe17648c7`.
- Installed `/usr/lib/postgresql/18/lib/pg_trickle.so` SHA-256:
  `c004afe9597030ee93baf03f08af0ee2ba6e08a6e6d17d82cef132975f14599d`.
- The full candidate provenance manifest is `candidate-provenance.json`.

The package and test source both identify commit `866a4b15…`. Later PR commits
changed documentation/evidence and one E2E refresh assertion. The production
runtime source did not change, but the E2E source did; use the f839255f record
for final candidate selection and results.

## Earlier reconciled-candidate Tier B

Command:

```sh
PGT_EXTENSION_DIR=target/release/pg_trickle-pg18 \
PGT_RELEASE_CANDIDATE_COMMIT=866a4b157bcf13f202c5686910ee4e5d00b81bfb \
DOCKER_PLATFORM=linux/arm64 PGS_E2E_PLATFORM=linux/arm64 \
PGT_RELEASE_MACHINE_FORMAT=1 \
python3 scripts/run_release_timescaledb_suite.py --tier B \
  --report-dir /private/tmp/pgtrickle-pr1871-arm64-866a4b15
```

The runner selected every required case and used zero retries. Each
TimescaleDB configuration passed 26/26 cases with zero failures, skips,
retries or exclusions. Native PostgreSQL 18.7 passed 6/6 with the same zero
counts. Per-configuration `qualification.json`, installation attestations,
performance reports and execution logs are retained under `tier-b/`.

| Configuration | PostgreSQL / TimescaleDB | Required cases | Passed / failed / skipped | Retries / excluded | ARM64 image ID | Pinned ARM64 base digest |
|---|---|---:|---:|---:|---|---|
| `timescaledb-pg18.7-2.31.2` | 18.7 / 2.31.2 | 26 | 26 / 0 / 0 | 0 / 0 | `sha256:8e369ecdefc29126cdc38028d35a90611ab6c8641f3288b482c6fca00f594412` | `sha256:6249ba4115d00aaa9c21671e7f58991c7bc83435f391af197e628adb380335bf` |
| `timescaledb-pg18.7-2.32.1` | 18.7 / 2.32.1 | 26 | 26 / 0 / 0 | 0 / 0 | `sha256:dcf7223d6bd16bd360109a0bf949a1f00d2a984b3e089c411679430ca6dd5e8b` | `sha256:ae7a4d07308978ee51ced221288d6644fe6193df1159059fb74f86af6b040a17` |
| `timescaledb-pg18.7-2.32.3` | 18.7 / 2.32.3 | 26 | 26 / 0 / 0 | 0 / 0 | `sha256:82fb57639318fba6e6ea16c275d5ba6bca56c40ad3eff939592d4f2b8d34ed9e` | `sha256:6707b596c7c1f8cd3bb8fad1871ba8234967b26fce9754ba1827bb05c03f403d` |
| `postgres-pg18.7-no-timescaledb` | 18.7 / no TimescaleDB | 6 | 6 / 0 / 0 | 0 / 0 | `sha256:c58ff27fd17bbad3e7664e30af4efe6369d20533a7d868ee4c816e56c176a307` | `sha256:34a90b5d3c95c75a8756202996ae03e73db36ddf9c477a41ddc363cb95327d5a` |

All reports recorded the same package payload and installed extension hashes
above. The required cases include ordinary/first-write rollover and
late-history capture, populated attachment, selected split/merge replacement,
zero-DML removal, manually invoked retention/columnstore jobs, restart with
committed CDC and independent consumers, persisted SQL restore, and the
existing native PostgreSQL controls. The expected upstream time-dimension
UPDATE rejection was checked with an unchanged source-row oracle.

The per-version one-run smoke results are characterization only:

| TimescaleDB | Ordinary refresh median / p95 ms | Total refresh ms | Ordinary rollover reinitializations | Post-compression reinitializations |
|---:|---:|---:|---:|---:|
| 2.31.2 | 52.47 / 79.22 | 887.38 | 0 | 2 |
| 2.32.1 | 51.09 / 62.46 | 833.84 | 0 | 2 |
| 2.32.3 | 51.60 / 66.01 | 838.45 | 0 | 2 |

Each smoke had two expected initial FULL materializations, no maintenance
FULLs, 11 logical chunks, a 2,009-row peak change buffer and one final row.
Compression still causes conservative reinitialization of both consumers; its
cause remains unresolved. These are one sample per TimescaleDB version, not
independent-axis scaling or causal attribution.

## Earlier reconciled-candidate chained TimescaleDB upgrade

`upgrade-chain.sh` is the executed command sequence; `upgrade-chain-r3.log`
retains its complete `bash -x` transcript and output. It used the exact
`866a4b15…` ARM64 package in the images above and one PostgreSQL 18.7 data
volume mounted at `/var/lib/postgresql`:

1. Started TimescaleDB 2.31.2, kept two rowstore chunks and two materialized
   rows, then committed a third source row without refreshing. Buffer rows
   were pending across container removal.
2. Started the 2.32.1 image on the same volume, executed
   `ALTER EXTENSION timescaledb UPDATE TO '2.32.1'`, observed the pending
   buffer and consumer frontier, and refreshed. The result was
   `DIFFERENTIAL|COMPLETED|merge`, `needs_reinit=false`, and exact bidirectional
   `EXCEPT ALL` equality.
3. Committed a fourth row, switched the same volume to the 2.32.3 image and
   executed `ALTER EXTENSION timescaledb UPDATE TO '2.32.3'`. The pending CDC
   survived; refresh and a later UPDATE both completed differentially with
   `needs_reinit=false` and exact native-query multiset equality.

The row-trigger source reports NULL for the WAL receipt/acknowledgement LSN
columns; the transcript records stable source identity, pending buffer row
counts, and the consumer's JSON frontier before and after both switches. This
single-consumer witness is a chained rowstore TimescaleDB upgrade with an
unchanged pg_trickle 0.111.0 package. It does not qualify a direct 2.31.2 →
2.32.3 edge, compressed data, a pg_trickle extension upgrade, either
extension-upgrade ordering, or the final v0.112.0 package.

Two initial script attempts are preserved as `upgrade-chain.log` and
`upgrade-chain-r2.log`; neither reached an upgrade. The first exposed Bash
expansion of SQL dollar quotes; the second exposed the E2E image's
preinstalled pg_trickle extension. The final script quotes SQL safely and
uses `CREATE EXTENSION IF NOT EXISTS` before verifying the version. No
qualification case was retried or skipped to hide either failure.

## Retention boundary

Hypertable TRIM, RETAIN and automatic delete-with-source remain disabled.
These lifecycle and upgrade witnesses do not establish execution-time
membership, alignment, locking, capture-continuity or protected historical
sealing proofs for PR 5b.

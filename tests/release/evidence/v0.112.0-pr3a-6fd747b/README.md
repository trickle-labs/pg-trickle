# PR 3A exact candidate lifecycle evidence

Candidate source: `6fd747b76c649328842d1a48937d7faec9fc1470`, based on integrated
main `c7a1204945196d6c045fe6d9ce889c61f0819753`. The required selection is the
`timescaledb-safety-and-sql` 29-case set plus the six native controls declared
in [`timescaledb-compatibility-matrix.json`](../../timescaledb-compatibility-matrix.json).

## Qualification

The hosted [AMD64 Tier B run 52217154388](https://github.com/trickle-labs/pg-trickle/actions/runs/52217154388)
passed 29/29 on each TimescaleDB version and 6/6 native controls. It recorded
zero failures, skips, retries, and exclusions.

The local ARM64 first attempt is preserved under `first-attempt/`. It passed
29/29 on 2.31.2 and 6/6 native controls. The 2.32.1 run had 28 passes and one
connection reset while starting `test_timescaledb_retention_alignment`; the
2.32.3 run had 27 passes and connection resets while starting
`test_timescaledb_hypertable_immediate_rejected_and_conversion_contained` and
after the intentional container restart in
`test_timescaledb_rollback_concurrency_restart_and_extension_order`. Retries
were disabled. Those incomplete version reports correctly leave every
operation disposition unqualified.

The follow-up under `serialized-follow-up/` ran the same declared selection
with one nextest test thread and zero retries. It passed 29/29 for 2.31.2,
2.32.1, and 2.32.3, plus 6/6 native controls. All 20 operation dispositions
qualified for each TimescaleDB version. The only execution change was test
concurrency; assertions and case selection were unchanged. No Docker `oom`
event was observed, so the first-attempt connection resets are retained as an
unresolved local container transport/startup failure rather than attributed to
memory pressure or treated as product failures.

Each report records its exact command, test-source digest, installed package
attestation, image identity, required and observed cases, and capability
results. Full installation attestations are retained as `installation.json.gz`
beside each report. `autonomous-policy-evidence.json` records the actual scheduled job
execution for each version. Job IDs were 1000 (retention) and 1001
(columnstore), both owned by `postgres`, scheduled at one second, and observed
with `Success` status. The witness made no `CALL run_job`, confirmed two
consumers at different frontiers, one source chunk remaining after retention,
one compressed chunk after columnstore conversion, protected recovery for both
consumers, and later differential DML. The fixtures ran as superuser;
non-superuser job ownership and privileges remain unqualified.

## Package and image identity

Both packages were built from the candidate with `just package-extension`,
verified by `scripts/candidate_provenance.py`, and installed into PostgreSQL
18.7 images. They are development packages reporting extension version
`0.111.0`; this evidence does not qualify the final v0.112.0 release package.

The package build used:

```sh
DOCKER_PLATFORM=linux/arm64 \
PGT_RELEASE_CANDIDATE_COMMIT=6fd747b76c649328842d1a48937d7faec9fc1470 \
PATH=/opt/homebrew/bin:$PATH just package-extension
```

The first local matrix command was:

```sh
DOCKER_PLATFORM=linux/arm64 \
PGT_RELEASE_MACHINE_FORMAT=1 \
PGT_RELEASE_CANDIDATE_COMMIT=6fd747b76c649328842d1a48937d7faec9fc1470 \
PGT_EXTENSION_DIR=/Users/grove/projects/pg-trickle1/target/light-e2e/pg_trickle-pg18 \
PATH=/opt/homebrew/bin:$PATH \
python3.15 scripts/run_release_timescaledb_suite.py --tier B \
  --report-dir /private/tmp/pgtrickle-pr3a-6fd-arm
```

For the ARM64 follow-up, a disposable copy of the same runner changed only
`--test-threads 2` to `--test-threads 1`; the script's generated `command`
arrays are retained in the qualification reports. Both runs selected the
matrix's full Tier B case set and disabled retries.

| Platform | Package payload SHA-256 | `pg_trickle.so` SHA-256 |
|---|---|---|
| linux/amd64 | `e827284017d91dedec25a1f86eb037e57470fe23f6de0722db6763a378c43f21` | `5972b7e9ba1f3c54c9c837a0c07c4e2bdc0dd2ffd2417b72a21d02f03dca0a74` |
| linux/arm64 | `16a7100e897c20600875478d1e46efc712c07bdfbb31624ca6b0ea4427bf36cb` | `5d8167e8c698a50dcd7d71350ac40ed01de200efdb66e811fae05bfd06905e65` |

The pinned image index and architecture-specific digests are in the matrix.
The qualification reports retain the built E2E image IDs and per-file package
attestations. The hosted run above is the exact zero-retry Tier B evidence;
the ARM64 reports are the exact local first attempt and serialized follow-up.

## Scope and handoff

Ordinary captured rollover remains differential with no unnecessary
reinitialization. Populated attachment, detach/removal, split/merge,
uncertain columnstore continuity, and autonomous retention use protected
recovery. Storage observations remain distinct from logical membership.
TimescaleDB TRIM, RETAIN, and automatic delete-with-source remain disabled.

PR 3D's integrated evidence found rowstore conversion preserved logical chunk
filenodes without reinitialization, while columnstore conversion changed
filenodes and conservatively reinitialized both consumers. The measured
39.40–41.09 ms recovery timing and performance attribution remain PR 3D scope;
the conservative recovery is retained because continuity under concurrent
topology changes is not proved. Ordinary rollover had zero unnecessary
reinitializations in the nine paired smoke runs reported by PR 3D.

PR 3B's scheduler recovery, restore, and upgrade witnesses remain separate
handoff work. The current matrix covers nine time-series SQL witnesses per
TimescaleDB version; broader SQL composition and time-series qualification in
#1665 remains PR 3C work.

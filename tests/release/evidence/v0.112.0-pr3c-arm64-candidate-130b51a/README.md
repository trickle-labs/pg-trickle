# PR 3C development-package Tier B evidence

This evidence is bound to candidate `130b51a30125ac336dcbbe4222def9adc63728b9`
and PostgreSQL 18.7 on Linux ARM64. It is development-package qualification;
it is not the frozen v0.112.0 release-package verdict.

## Exact candidate identity

- Package payload SHA-256:
  `1d7c0c1c925d43b971eafd08f08a1e4a67f08a3835041d9e6f52ba64e09569a7`
- Installed `pg_trickle.so` SHA-256:
  `917e8838754b93c51452f089b58242a650a40b42bab70e109ae1d264b50fcfce`
- Platform: `linux/arm64`; package profile: release; feature: `pg18`;
  instrumentation: none; package version: 0.111.0.
- Package provenance: [`candidate-provenance.json`](candidate-provenance.json).
- Exact four-configuration matrix with task-owned image tags:
  [`matrix-arm64.json`](matrix-arm64.json).

## Command

The suite was run with the repository release-machine report mode, retries
disabled, and the exact candidate package directory:

```sh
PGT_EXTENSION_DIR=target/light-e2e/pg_trickle-pg18 \
PGT_RELEASE_CANDIDATE_COMMIT=130b51a30125ac336dcbbe4222def9adc63728b9 \
PGT_RELEASE_MACHINE_FORMAT=1 PGT_RELEASE_NEXTEST_RETRIES=0 \
DOCKER_PLATFORM=linux/arm64 PGS_E2E_PLATFORM=linux/arm64 \
python3 scripts/run_release_timescaledb_suite.py --tier B \
  --matrix /private/tmp/pr3c-arm64-matrix.json \
  --report-dir /private/tmp/pr3c-arm64-exact-run2
```

The complete report tree is under
[`attempt-02-exact-tier-b`](attempt-02-exact-tier-b/). Each
`qualification.json` binds the candidate package, installed library, image
ID, PostgreSQL version, case selection, retry count, and observed results.
TimescaleDB reports also retain per-case SQL reports, autonomous-policy
evidence, performance smoke output, and installation attestations.

| Configuration | Image ID | Cases passed | Failed | Skipped | Retries | Exclusions |
|---|---|---:|---:|---:|---:|---:|
| PostgreSQL 18.7 / TimescaleDB 2.31.2 | `sha256:873af28d446cd4a52667db724896f3fbaea90698d44b787e43ff76b98858e41d` | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7 / TimescaleDB 2.32.1 | `sha256:a13d9a70df1ff5eb514642fc09ca7231d5c04e236bc90f39d725b6cd24a76d6a` | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7 / TimescaleDB 2.32.3 | `sha256:3eff3828acdd5421fdd73eeb4c173e5ace7c2a6cd034bb0843083b513d6daba1` | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7 / native controls | `sha256:e50239ad71ecbc3f26860c342ffb7025786c34f194088aed8231e58c94ad0ec4` | 6/6 | 0 | 0 | 0 | 0 |

All three TimescaleDB image records name the pinned upstream image digest,
this task-owned native candidate base image, and `linux/arm64`. The native
control confirms TimescaleDB is absent. The TimescaleDB selections include all
six new PR 3C composition cases plus 29 existing lifecycle, SQL, recovery,
compatibility, and oracle witnesses.

## Hosted AMD64 Tier B

The hosted exact-candidate Tier B run
[#52308428091](https://github.com/trickle-labs/pg-trickle/actions/runs/52308428091)
completed successfully on candidate `130b51a30125ac336dcbbe4222def9adc63728b9`.
Its downloaded reports are retained in
[`attempt-03-hosted-amd64-tier-b-run-52308428091`](attempt-03-hosted-amd64-tier-b-run-52308428091/).

- Package payload SHA-256:
  `291d21128c7b824f1f20e2cd6701203ca692dd3df141244afba9552e6972e858`
- Hosted package archive SHA-256:
  `88f5486058b15937919c4cf41659d50907586e27bbb5311415042718ffbb2443`
- Installed `pg_trickle.so` SHA-256:
  `e5b5b232a6a225d8e91aed5db5876a057aeaf3bd48297fcadeaa9a78727fdda8`
- Platform: `linux/amd64`; PostgreSQL 18.7; release profile; `pg18` feature;
  no instrumentation; extension version 0.111.0.

| Configuration | Image ID | Cases passed | Failed | Skipped | Retries | Exclusions |
|---|---|---:|---:|---:|---:|---:|
| PostgreSQL 18.7 / TimescaleDB 2.31.2 | `sha256:15599ab39864cb929e372810db7f161fdd8b5b9465866443551eff055444ebda` | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7 / TimescaleDB 2.32.1 | `sha256:33f1c7c1184e2fff021d0e91cbafbed5daaa7f7a81d3dc338d0f3a39c049d394` | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7 / TimescaleDB 2.32.3 | `sha256:98864324d1c74a803cb92618f1057297667bb4571e886e03facc891c158d3dd7` | 35/35 | 0 | 0 | 0 | 0 |
| PostgreSQL 18.7 / native controls | `sha256:4708c207d6e1e0c36082a1419463d89375f8b38d9052341d397dbf16bf734ba3` | 6/6 | 0 | 0 | 0 | 0 |

The qualification reports retain the pinned upstream image digests, image
IDs, exact selected cases, installation attestations, per-case SQL output,
autonomous-policy evidence, and performance smoke results.

Across both architectures, all eight required configurations passed 222/222
case executions, with zero failures, skips, retries, or exclusions.

## Preserved first invocation

[`attempt-01-invocation-setup`](attempt-01-invocation-setup/) retains the
first runner invocation. It exited before starting E2E cases because I omitted
`PGT_RELEASE_MACHINE_FORMAT=1`; the non-machine report wrapper then required a
manifest that this qualification runner does not initialize. Its reports
show zero observed and zero executed cases. The corrected invocation above
used a fresh report directory. This is retained as an invocation/setup
failure, not counted as test coverage or a passing attempt.

## Remaining gates

The exact-candidate development-package Tier B matrix passed on ARM64 and
AMD64 for all three TimescaleDB versions and native PostgreSQL controls.
General restore and upgrade composition remains dependent on PR #1884; this
evidence does not close that dependency. Stage B1 can use the aligned and
non-aligned removal, late historical data, multiple-consumer, and downstream
SQL results, but this is not Stage B2 activation evidence. Public hypertable
TRIM, RETAIN, automatic delete-with-source, and managed source removal remain
disabled. The exact frozen v0.112.0 release package remains a separate release
gate.

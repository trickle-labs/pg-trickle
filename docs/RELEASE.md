# Release Process

This document describes how to create a release of **pg_trickle**.

## Overview

Releases are automated via GitHub Actions. Pushing a version tag (`v*`)
triggers the [Release workflow](https://github.com/trickle-labs/pg-trickle/blob/main/.github/workflows/release.yml), which:

1. Runs version-sync and release qualification checks for the exact tag.
2. Builds extension packages for Linux (amd64 and arm64), macOS Apple Silicon (arm64), and Windows (amd64).
3. Smoke-tests and qualifies the packaged Linux amd64 candidate against PostgreSQL 18 (including heavy vector/RAG suites, ASan unsafe-boundary suites, and the standalone field regression suite).
4. Creates the GitHub Release and publishes the CNPG extension image only after qualification succeeds.

### Field Regression Release Gate

Beginning with `v0.109.0`, `release.yml` runs `qualification-field-regressions` (`scripts/run_release_suite.py --suite field-regressions`) against `pg_trickle_release_candidate:local` built directly from `dist/release-linux-amd64/*.tar.gz`:

- **Required variants**: `1488-on`, `1552-sum`, `1552-max`, `1565-adaptive-off`, `1565-adaptive-on`, and `1486-holdback` (covering `#1488`, `#1552`, `#1565`, and `#1486`).
- **Exact-package attestation**: Every container run attests the installed candidate payload via `scripts/release_install_attestation.py` and binds `qualification-logs/raw/field-regressions.json` into `RELEASE-EVIDENCE.json`.
- **Fail-closed semantics**: Only `PASS` (exit `0`) qualifies a release; `FAIL` (exit `1`), `INCONCLUSIVE` (exit `2`), and `ERROR` (exit `3`) all mark the suite failed and block release publication without silent waivers. See [tests/repro/field-regressions/README.md](../tests/repro/field-regressions/README.md) for investigation procedures.

The release evidence binds each archive digest to the candidate commit. The
Linux amd64 archive receives the packaged live-runtime suites; Linux arm64,
macOS Apple Silicon (arm64), and Windows amd64 are reported as build-only unless
their own runtime suites are added and executed. v0.105.3 also reruns both DVM
regressions against the published v0.105.2 Linux package and requires those
negative controls to fail before it qualifies the new package.

### v0.111.0 qualification and retry procedure

[Attempt 1 of run 51533052224](https://github.com/trickle-labs/pg-trickle/actions/runs/51533052224)
on `a3a8dbf6f0c18ebb78d72cc4a029b24aa8e31f9a` remains **NO-GO**.
Routing, preflight, S1 at the approved 40/min floor and three packages passed.
No mandatory suites, cases, shards or Criterion comparisons ran. There is no
final evidence to publish. Preserve the [original verdict and digests](https://github.com/trickle-labs/pg-trickle/issues/1805#issuecomment-8026538204).
Use a fresh qualification-only campaign after separate preflight and freeze.

- **Runner availability.** [The macOS job](https://github.com/trickle-labs/pg-trickle/actions/runs/51533052224/job/159288537579)
  acquired no runner in 15m02s and ran zero steps. GitHub reported failed
  acquisition and warned of ARM64 capacity constraints. The same annotations
  and wait occurred [on December 17](https://github.com/trickle-labs/pg-trickle/actions/runs/50106277970/job/154526018890).
  Of the 15 macOS builds in the preceding 19 Release runs, 14 succeeded.
  This indicates recurring hosted allocation failures. The notice alone
  cannot establish the precise capacity cause. The 30-minute execution timeout,
  disabled matrix fail-fast and disabled in-progress cancellation show no
  repository cause. Keep [macos-15 on ARM64](https://docs.github.com/en/actions/reference/runners/github-hosted-runners)
  and the native architecture check. Check Actions service health before the
  next attempt. If allocation fails again, retain timestamps and annotations,
  stop at NO-GO and escalate both examples to GitHub Support before another
  authorized attempt. Do not automatically rerun jobs.
- **Package selection.** Keep `release-*` downloads in separate directories
  so unexpected artifacts remain detectable. `scripts/select_release_packages.py`
  verifies the run-specific route separately and accepts one exact version,
  PostgreSQL major, platform, archive root and build identity per package.
  The previous glob passed routing JSON into the package validator. That
  failure was reproduced offline because aggregation never started. The
  matrix retains four platforms, including mandatory macOS ARM64 and
  best-effort Windows AMD64. Publication-only delivery requires all four pins.
- **Dependencies.** [#1815](https://github.com/trickle-labs/pg-trickle/issues/1815)
  separates the native Linux AMD64 build from the three other platform builds.
  Both build jobs depend on preflight and S1 and share exactly the same
  package-build steps. Linux smoke gates all four execution lanes; they can
  finish even when macOS allocation fails. Aggregation retains diagnostics
  and individual lane evidence, but final release evidence cannot pass until
  the other platform build job succeeds and the original package checks pass.
  Both build jobs, the smoke test, all lanes, aggregate and CNPG checks remain
  mandatory under the existing platform tiers. Diagnostic stage dispositions
  are not acceptance evidence: matrix-child outcomes must be obtained from
  the original workflow job metadata, and each suite's actual execution and
  artifact identity still needs verification. The two CNPG builds still
  follow the mandatory aggregate gate. No package is built twice.
  With a slow platform runner the theoretical critical path is reduced by
  overlapping its remaining build/queue time with Linux smoke and qualification.
  With a cancelled platform job the Linux lanes can use their normal full
  runner budgets even though publication remains blocked; this is useful
  only if the evidence is retained for an authorized recovery. Cancel the
  entire run explicitly if the candidate itself is abandoned. Actual
  overlap, total runner time and recovery time will be measured in the next
  authorized qualification (#1669); no hosted timing improvement is claimed.
- **Publication and recovery.** Direct publication verifies Criterion
  execution shards from the parallel plan separately from the 15 case shards.
  It checks measured labels against the paired samples and the retained raw
  archives against their recorded hashes. [#1784](https://github.com/trickle-labs/pg-trickle/issues/1784)
  requires original release evidence. [#1785](https://github.com/trickle-labs/pg-trickle/issues/1785)
  has no missing-package or ASan worker and its workflow does not emit the
  final v2 acceptance record. [#1814](https://github.com/trickle-labs/pg-trickle/issues/1814)
  tracks these gaps and rebuild invalidation.

- **Qualification manifest & gate:** [`tests/release/v0.111.0-qualification.json`](../tests/release/v0.111.0-qualification.json)
  (54 suites, 69 required cases, 15 required shards across 20 parallel jobs),
  validated by [`scripts/v0_111_0_release_gate.py`](../scripts/v0_111_0_release_gate.py).
  Retains all 49 inherited v0.110.0 suites, adds `published-upgrade-1100`,
  `scheduler-eligibility-1681` (#1681/#1793 + #1671/#1799),
  `bounded-join-refresh-1671` (#1671/#1792, #1671/#1798, and #1642/#1648 keyless witnesses),
  `frontier-keys-1682` (#1682/#1787), and `shadow-full-containment`, and adds
  both #1791 centroid limit-probe cases to `pgvector-0.8.7` and `pgvector-1.0.0`.
  #1789/#1796 reuses `immediate-nested-join-1762` plus the structural cache-key
  unit regression in `src/dvm/diff.rs`.
- **Performance baseline & Criterion policy:** compares against published
  `v0.110.0` (release tag `9262c298980e30fe3abf99a56c7276223cf11062`; distinct
  qualified runtime `e8ca5818536b8e9de1c01625ba126c7cdf77432d`) using the
  approved PR #1797 methodology ([`benchmarks/criterion-qualification/README.md`](../benchmarks/criterion-qualification/README.md)):
  Ubuntu 24.04 native Linux/AMD64, 3 seeded balanced pairs, blocking only when
  median relative slowdown is >10% and median absolute slowdown is >=250 ns,
  explicit `material_pair_outliers_below_median_gate` warnings, and fail-closed
  provenance/completeness checks. Bounded validation run `51278743726` is not a
  universal false-positive guarantee.
- **#1669 wall-time comparison:** captured during normal v0.111.0
  qualification via `scripts/assemble_release_qualification.py` (end-to-end
  wall time, critical path, shard durations, queueing/setup, aggregate runner
  minutes, 3-pair Criterion overhead, and RAG/centroid/subscription durations),
  compared with v0.110.0 run `50874873675` and pre-parallel runs (368–444 min),
  accounting for runner heterogeneity and the 3-pair Criterion policy.
- **Recovery & publication compatibility:** preserves v2 recovery compatibility
  with `#1785` (`scripts/qualification_recovery.py`, PR #1803) and preserves
  original `provenance.baseline`, `provenance.candidate`,
  `provenance.environment`, execution order, diagnostic warnings, raw archive
  checksums, and exact package digests for `#1784`.
- **Development vs. qualified evidence:** local/laptop measurements for #1681
  and #1671 are development evidence only, not hosted release qualification.

### v0.110.0 qualification record (historical)

v0.110.0 was published on 2026-12-21. The accepted release tag is
`9262c298980e30fe3abf99a56c7276223cf11062`; the qualified runtime candidate is
`e8ca5818536b8e9de1c01625ba126c7cdf77432d`. CNPG recovery run `50907643810`,
attempt 1, succeeded. Publication tooling is at
`d5736a205bfd92d430396f1f2f5ce3475e`. Tracker [#1755](https://github.com/trickle-labs/pg-trickle/issues/1755#issuecomment-7929699025)
contains the public-channel, checksum, provenance and post-install evidence.
The historical failed runs and their dispositions remain recorded there.
The ordinary Release workflow is active, and no v0.110.0 qualification or
publication run is currently in progress. Keep the contract and procedure
below as historical evidence; do not repeat v0.110.0 qualification or
publication.

The authoritative v0.110.0 acceptance contract is
[`tests/release/v0.110.0-qualification.json`](../tests/release/v0.110.0-qualification.json),
validated by [`scripts/v0_110_0_release_gate.py`](../scripts/v0_110_0_release_gate.py).
It retains the v0.109.0 correctness suites, resource limits and performance
budgets, adds the installed polling and window witnesses, and keeps published
v0.109.0, v0.108.3 and v0.106.1 upgrade coverage. It does not change the
v0.106.1 supported upgrade floor or existing PostgreSQL, pgvector or
TimescaleDB claims.

The exact-package error-transparency suites compare PostgreSQL diagnostics
with and without pg_trickle, check both hook orders and transaction recovery,
and retain the complete-window CDC regressions (`contract-candidate-e2e` runs on
PostgreSQL 18.6 matching the release build headers, with PostgreSQL 18.7 also
qualified separately alongside `timescaledb-2.32.3`). A separate exact-package
light-E2E case checks PostgreSQL 18.6. The instrumented suite also requires
repeated worker error recovery and rethrow coverage.
The source package includes a pinned upstream error-handling backport for
`pgrx-pg-sys` 0.18.0; no pgrx version upgrade or catalog rewrite is required
for that correction. A server restart loads the replacement library when
pg_trickle is in `shared_preload_libraries`.

Starting with v0.110.0, official macOS packages are limited to Apple Silicon
(ARM64); Intel macOS archives are not built or included in release qualification.
This applies to prebuilt release support. Source builds are not blocked by
architecture, but Intel Mac builds are outside the official support contract.

After the release-preparation PR is merged, freeze the exact main revision and
record it in release tracker [#1755](https://github.com/trickle-labs/pg-trickle/issues/1755).
Run the Release workflow on that revision with `qualification_only=true`.
The run builds and verifies Linux amd64/arm64 and macOS Apple Silicon (arm64)
packages, plus the best-effort Windows amd64 package, then executes the versioned
qualification plan against the exact Linux package. Qualification-only mode
requires a non-release branch ref (use `main` after merge), builds and inspects
the CNPG amd64/arm64 images without registry login or push, and skips release
and multi-architecture manifest publication. The separate GHCR publisher also
requires a successful Release workflow run from a pushed release tag, so this
manual qualification run cannot start downstream image publication.

The required polling and window witnesses use installed Linux/amd64 packages
on PostgreSQL 18.7 and retain their raw measurements. Polling evidence reports
source reads, comparison work, snapshot writes, WAL, filenode and refresh
latency. Window evidence covers 100,000 stored rows, 1/16/128/512 changed
partitions with and without an index, plans, buffers, matching work and
latencies. Historical benchmark evidence is retrieved from the versioned
external archives and checked against pinned sizes and SHA-256 values. The
PGXN preflight builds and verifies a source archive, builds from the extracted
archive, smoke-tests fresh install and the published v0.109.0 upgrade, and checks
supported upgrades plus plain and overlaid v0.106.0 rejection on the candidate
package; it does not upload the archive.

Record every gate, package digest and candidate provenance result in tracker
#1755. A skipped, missing, failed or stale required result is not a pass.
Only the completed current-candidate contract can produce a release GO; tag,
GitHub release, container image and PGXN publication remain a separate
maintainer-authorized action.

The separate [GHCR image workflow](https://github.com/trickle-labs/pg-trickle/blob/main/.github/workflows/ghcr.yml)
and [PGXN workflow](https://github.com/trickle-labs/pg-trickle/blob/main/.github/workflows/pgxn.yml)
start only after the Release workflow succeeds for that tag. That workflow
publishes the main PostgreSQL image, including mutable `pg18` and `latest`
aliases, while PGXN publishes the source archive.

### Publication-only delivery for accepted qualified releases

Use the manually dispatched [publication-only workflow](../.github/workflows/release-publish-qualified.yml)
after a release has completed all mandatory qualification gates. Direct
qualification must have a passing final result. If the original run was
interrupted, use the separately authorized #1785 recovery workflow and pin its
accepted result; publication does not perform qualification recovery. The
historical v0.110.0 schema-v1 contract and its retained evidence stay unchanged.

1. **Complete qualification.** Run the ordinary `release.yml` campaign for the
   release candidate and verify every required proof layer, package, and final
   acceptance result. For an authorized recovery, finish #1785 and retain its
   `QUALIFICATION-RECOVERY-ACCEPTANCE.json`, recovery contract, approval, run,
   and artifact identities. Keep runtime candidate, intended release revision,
   qualification run, recovery run, and publication tooling revisions distinct.
2. **Create the schema-v2 publication contract.** Add
   `tests/release/v<version>-publication.json` using
   [`publication-contract-v2.schema.json`](../tests/release/schemas/publication-contract-v2.schema.json).
   Pin the qualification contract and `RELEASE-EVIDENCE.json`, the exact four
   platform package artifact IDs and both wrapper/package SHA-256 values, the
   PGXN archive filename/size/SHA-256 and runtime source commit, accepted
   release revision, trusted publication tooling commit, and any #1785 recovery
   records. Runtime/release differences may list only release metadata or
   Markdown documentation paths; build and runtime inputs stay identical.
3. **Authorize and register.** Set a short `authorization.expires_at`, calculate
   `authorization.contract_sha256` with `approval_contract_sha256()` from
   `scripts/recover_v0_110_0_release.py`, and post an explicit admin approval on
   the release tracker. The comment must name the version/tag, intended release
   SHA, runtime SHA, original qualification run/attempt and contract digest,
   trusted publication tooling SHA, every package identity/checksum, PGXN
   identity/checksum, and every recovery approval/run/artifact identity. Set
   `accepted-qualified-releases.json` to the exact release identities and the
   raw publication-contract file SHA-256. Commit the contract and registry to
   `main` before dispatch. The trusted publication tooling SHA must be an
   ancestor of the commit that adds the contract, and the tooling pin excludes
   the release registry and per-release contract to avoid a self-referential
   hash. The normal release router checks the live approval, runtime/release
   equivalence, tooling pin, original run and attempt, qualification and
   recovery result contents, and exact package bytes before it can skip
   qualification. A missing or invalid proof follows ordinary qualification.
   Successful route decisions are recorded in a run-bound artifact consumed by
   GHCR and PGXN; a missing or mismatched marker stops those channel jobs.
4. **Dry-run and publish.** First dispatch `release-publish-qualified.yml` from
   `main` with `release_tag=v0.111.0`, `mode=dry-run`, and `stages=all`. Review
   the verified publication bundle and `DRY-RUN-RECORD.json`. Then dispatch
   `mode=publish`, `stages=all`. The workflow verifies original evidence and
   packages, reassembles only the container images from the verified packages,
   and does not rebuild the extension or rerun Criterion. For retries, use
   `mode=verify-only` to inspect destinations, or `mode=publish` with one of
   `tag`, `github-release`, `ghcr-ext`, `ghcr-postgres`, or `pgxn`. Matching
   artifacts are verified and skipped; a conflicting destination stops that
   stage without replacement. GitHub Release assets are uploaded before
   `SHA256SUMS.txt`, so an interrupted upload can resume from the exact
   checksum-pinned files. A retry verifies the original publication attempt's
   validation job and destination bytes, even if a later publication step
   failed. Repeat the failed stage after resolving the
   destination issue; successful stages are idempotent. Each approved recovery
   acceptance is published with the exact pinned
   `QUALIFICATION-RECOVERY-EVIDENCE-<run-id>.zip`, retaining Criterion raw
   archives introduced by recovery with their original checksum.
5. **Verify public endpoints.** Check the GitHub Release is published and its
   assets match the contract; inspect both versioned GHCR manifests and their
   amd64/arm64 payloads; verify aliases do not point to an older conflicting
   release; and download the versioned PGXN archive to compare its SHA-256.
   For example:

   ```bash
   gh release view v0.111.0 --json tagName,isDraft,assets
   docker buildx imagetools inspect ghcr.io/trickle-labs/pg_trickle-ext:0.111.0 --raw
   docker buildx imagetools inspect ghcr.io/trickle-labs/pg_trickle:0.111.0-pg18.6 --raw
   curl -fL -o /tmp/pg_trickle-0.111.0.zip \
     https://master.pgxn.org/dist/pg_trickle/0.111.0/pg_trickle-0.111.0.zip
   sha256sum /tmp/pg_trickle-0.111.0.zip
   ```

The first production use of this reusable workflow is the maintainer-authorized
v0.111.0 publication. A dry-run verifies the implementation path only; it does
not establish production acceptance.

### Targeted qualification recovery (v0.111.0 and later)

For interrupted or partially failed release qualification on `v0.111.0` and
subsequent releases, use the version-independent framework in
[`scripts/qualification_recovery.py`](../scripts/qualification_recovery.py) and
the reusable non-publishing workflow
[`.github/workflows/release-qualification-recovery.yml`](../.github/workflows/release-qualification-recovery.yml).
Historical `v0.110.0` recovery contracts, scripts, workflows, and failed-run
records remain frozen and read-only compatible through `load_any_recovery_contract`.

The schemas are committed at
[`tests/release/schemas/qualification-recovery-contract-v2.schema.json`](../tests/release/schemas/qualification-recovery-contract-v2.schema.json)
and
[`tests/release/schemas/qualification-recovery-acceptance-v2.schema.json`](../tests/release/schemas/qualification-recovery-acceptance-v2.schema.json).

#### Failure classification allowlist

| Failure category | Recoverable | Action | Required treatment |
|---|---|---|---|
| `evidence_aggregation_or_parsing_defect` | Yes | `replay` | Replay verified original evidence |
| `execution_count_extraction_defect` | Yes | `replay` | Reconstruct counts from genuine machine-readable results |
| `runner_cancellation_or_infra_interruption` | Yes | `rerun` | Rerun only affected stages |
| `packaging_verification_tooling_failure` | Yes | `rerun` | Correct tooling and rerun affected verification stages |
| `cnpg_build_or_payload_verification_interruption` | Yes | `rerun` | Recover only affected platform stages |
| `missing_or_expired_evidence` | Yes | `rerun` | Rerun affected stages if safely authorized |
| `correctness_failure` | No | `block` | Remain blocked |
| `durability_failure` | No | `block` | Remain blocked |
| `security_failure` | No | `block` | Remain blocked |
| `performance_regression` | No | `block` | Remain blocked |
| `unknown_or_ambiguous_failure` | No | `block` | Remain blocked pending investigation |

Any unlisted category fails closed as blocked. Genuine runtime, durability,
security, or Criterion regression failures cannot be recovered or waived.

#### Maintainer procedure

1. **Diagnose the failure.** Inspect the original `release.yml` run, attempt,
   logs, and retained artifacts. Confirm whether the underlying execution passed
   and only aggregation/parsing failed, or whether an infrastructure or tooling
   interruption prevented completion. Never rewrite the original workflow
   conclusion.
2. **Classify recoverability.** Map each affected stage to one category in the
   allowlist above. If any failure is a genuine correctness, durability,
   security, performance, or ambiguous failure, stop and fix the root cause in
   a new candidate instead of recovering.
3. **Author and authorize the v2 recovery contract.** Pin the release version,
   frozen runtime candidate SHA, intended release SHA (if different), original
   `release.yml` run/attempt/workflow identity, qualification contract path and
   SHA-256, exact package and evidence artifact IDs and SHA-256s, approved
   recovery tooling SHA, bounded execution budget (`max_recovery_attempts` and
   `max_total_stage_runs`), permitted diff paths, and exact `allowed_stages`.
   Build-input changes (`src/`, `sql/`, `Cargo.toml`, `vendor/`, Dockerfiles,
   etc.) cannot be treated as evidence-equivalent without
   `allows_package_rebuild: true` and explicit re-authorization of dependent
   stages. Compute the digest with
   `python3 scripts/qualification_recovery.py contract-hash --contract <file>`
   and post an explicit admin approval comment on the release tracker naming
   the version, source run/attempt, candidate/intended/tooling commits,
   approved stages, contract SHA-256, and confirming no publication or tag is
   authorized.
4. **Review the non-executing recovery plan.** Validate locally or dispatch
   `release-qualification-recovery.yml` with `mode=plan`:
   ```bash
   python3 scripts/qualification_recovery.py validate-contract --contract tests/release/v0.X.Y-recovery.json
   python3 scripts/qualification_recovery.py plan --contract tests/release/v0.X.Y-recovery.json --verify-git
   ```
   Confirm every unaffected passing stage (especially successful Criterion
   shards) is marked `reused`, only authorized stages are `replayed` or `rerun`,
   and `blocked` is empty.
5. **Replay evidence or rerun affected stages.** Dispatch
   `release-qualification-recovery.yml` from `main` with `mode=recover`. The
   workflow has strictly read-only permissions and never publishes tags,
   GitHub Releases, GHCR images, or PGXN archives. Evidence replay verifies
   original ZIP/log/measurement checksums and keeps original files untouched
   alongside derived output. CNPG recovery uses copy-only payload verification
   from the verified original Linux packages. Targeted shard reruns verify the
   original package checksum before invoking `run_release_qualification_job.py`.
6. **Validate the final v2 acceptance record.** Confirm every required suite,
   case, platform package, CNPG platform, and Criterion shard passes with zero
   missing or duplicate items. For Criterion evidence under the approved PR #1797
   methodology (three predetermined adjacent pairs, regression only when median
   relative increase `> 10%` and median absolute increase `>= 250 ns`), verify
   that original baseline/candidate provenance, runner/provider/image, CPU
   topology and `measurement_cpu_id`, toolchain, execution order strategy/seed,
   all three pairs, `diagnostic_warnings`, and raw archive path/size/SHA-256
   are preserved byte-for-byte unchanged. The pinned acceptance artifact must
   include every recovered raw archive that is not already present in the
   original qualification evidence ZIP; publication verifies each archive
   checksum and matches its environment, build, order, and sample identities
   to the accepted comparison. Validate the record with:
   ```bash
   python3 scripts/qualification_recovery.py validate-acceptance \
     --acceptance QUALIFICATION-RECOVERY-ACCEPTANCE.json \
     --expected-version 0.X.Y \
     --expected-candidate <runtime-sha> \
     --expected-evidence-sha256 <original-release-evidence-sha256> \
     --result-artifact-id <uploaded-acceptance-artifact-id> \
     --result-artifact-sha256 <uploaded-acceptance-artifact-sha256> \
     --output-entry recovery-entry.json
   ```
7. **Hand off to publication-only delivery (#1784).** Attach the validated
   `recovery_records[]` entry emitted by `validate-acceptance` to the v2
   publication contract consumed by `release-publish-qualified.yml`. The
   publication workflow validates and preserves this record without rerunning
   qualification or Criterion.

### v0.107.0 evidence and support tiers

The [v0.107.0 qualification contract](../tests/release/v0.107.0-qualification.json)
declares each required artifact and suite. The evidence writer accepts suite
records emitted by the release runner. It checks the candidate commit, package
digest, suite command, workload, test counts, PostgreSQL version, and retained
log digest before it can pass the release.

The contract gives Linux amd64 the runtime-qualified tier. Linux arm64 and
macOS arm64 are build-only. Windows amd64 is best-effort and optional. The
evidence manifest records build, install, runtime, upgrade, and reproducibility
status separately for every package. Reproducibility stays `not_checked` until
the workflow runs two clean builds and compares their outputs.

The live database suite runs keyed aggregation, skewed join aggregation, and a
small Graph V1 dependency graph. It compares source writes with no maintenance,
capture-only, and active refresh. Graph cases also run with output consumers
disabled and active. The suite fixes the table size, 25 ms write-batch cadence,
1 s active-refresh cadence, warmup, repetitions, and measurement window in the
contract. It checks exact results and differential strategy, then records write
latency, throughput, refresh latency, freshness, CPU, memory, WAL, backlog,
temporary spill, output-log growth, and database growth.

The workload gate limits p50 source-write latency overhead from active refresh
to the capture-only baseline to 15%. This isolates refresh work from the fixed
CDC capture cost. Criterion gates regressions above 10% when the absolute
increase is at least 50 ns; smaller percentage-only changes remain visible in
the retained evidence but do not fail the release. The release attaches raw
measurements, Criterion estimates, suite records, and logs. The manifest
distinguishes live runtime evidence from build-only status and static
upgrade-completeness checks.

## Prerequisites

- Push access to the repository (or a PR merged by a maintainer)
- All CI checks passing on `main` (verify the last run on the version-bump commit succeeded)
- The version in `Cargo.toml` matches the tag you intend to push
- Required GitHub secrets configured (see [Required GitHub Secrets](#required-github-secrets) below)

## Required GitHub Secrets

The release automation uses the following GitHub Actions secrets. Set them
under **Settings → Secrets and variables → Actions → New repository secret**.

| Secret | Used by | Description |
|--------|---------|-------------|
| `PGXN_USERNAME` | `pgxn.yml` | Your PGXN account username. Used to authenticate the `curl` upload to [PGXN Manager](https://manager.pgxn.org/) when publishing source archives to the [PostgreSQL Extension Network](https://pgxn.org/). Register at [pgxn.org](https://pgxn.org/). |
| `PGXN_PASSWORD` | `pgxn.yml` | Password for the PGXN account above. Never hardcode this — it must be stored as a secret so it is never exposed in logs or committed to the repository. |
| `CODECOV_TOKEN` | `coverage.yml` | Upload token for [Codecov](https://codecov.io/). Used to publish unit and E2E coverage reports. Obtain it from the Codecov dashboard after linking the repository. The workflow degrades gracefully (`fail_ci_if_error: false`) if absent. |
| `BENCHER_API_TOKEN` | `benchmarks.yml` | API token for [Bencher](https://bencher.dev/), the continuous benchmarking platform. Used to track Criterion benchmark results on `main` and detect regressions on pull requests. The benchmark steps are **skipped entirely** when this secret is absent, so CI still passes without it. Create a project at bencher.dev and copy the token from the project settings. |

> **Note:** The `GITHUB_TOKEN` secret is provided automatically by GitHub
> Actions and does not need to be configured manually. It is used by the
> release workflow to create GitHub Releases, by the Docker workflow to push
> images to GHCR, and by Bencher to post PR comments.

## Step-by-Step

### 1. Decide the version number

Follow [Semantic Versioning](https://semver.org/):

| Change type                        | Bump    | Example         |
|------------------------------------|---------|-----------------|
| Breaking SQL API or config change  | Major   | `1.0.0 → 2.0.0` |
| New feature, backward-compatible   | Minor   | `0.1.0 → 0.2.0` |
| Bug fix, no API change             | Patch   | `0.2.0 → 0.2.1` |
| Pre-release / release candidate    | Suffix  | `0.3.0-rc.1`     |

### 2. Update the version

Three files must have their version bumped together:

```bash
# 1. Cargo.toml — the canonical version source for the extension
#    Change:  version = "0.7.0"  →  version = "0.8.0"

# 2. META.json — the PGXN package metadata
#    Change both top-level "version" and the nested "provides" version

# 3. CHANGELOG.md
#    Rename ## [Unreleased] → ## [0.8.0] — YYYY-MM-DD
#    Add a new empty ## [Unreleased] section at the top
```

The `just check-version-sync` script enforces version consistency across the workspace.

The extension control file (`pg_trickle.control`) uses
`default_version = '@CARGO_VERSION@'`, which pgrx substitutes automatically at
build time — **no manual edit needed** there.

After editing, verify all version-related files are in sync:

```bash
just check-version-sync
```

### 3. Commit the version bump

```bash
git add Cargo.toml META.json CHANGELOG.md
git commit -m "release: v0.8.0"
git push origin main
```

### 4. Wait for CI to pass and verify upgrade completeness

Ensure the [CI workflow](https://github.com/trickle-labs/pg-trickle/blob/main/.github/workflows/ci.yml) passes on `main` with
the version bump commit. All unit, integration, E2E, and pgrx tests must be
green.

**Critical:** Before tagging, verify that the upgrade script covers all SQL schema changes:

```bash
# Run comprehensive upgrade completeness checks
just check-upgrade-all

# If any check fails (e.g. "ERROR: X new function(s) missing from upgrade script"),
# fix the issue by adding the missing SQL objects to:
#   sql/pg_trickle--<prev>--<new>.sql
#
# Then re-run until all checks pass:
just check-upgrade-all  # Should print "All 15 upgrade step(s) passed completeness checks."
```

**Why this matters:** New SQL functions, views, tables, and columns added in any prior
release must be carried forward in the upgrade script, even if the current release
doesn't change them. The upgrade script is the source of truth for what PostgreSQL
applies when users run `ALTER EXTENSION pg_trickle UPDATE`.

Confirm the local and CI upgrade-E2E defaults were advanced to the new release:

```bash
just check-version-sync  # Verifies ci.yml, justfile, and test defaults
```

### 5. Create and push the tag

```bash
git tag -a v0.2.0 -m "Release v0.2.0"
git push origin v0.2.0
```

This triggers the Release workflow automatically.

### 6. Monitor the release

Watch the [Actions tab](https://github.com/trickle-labs/pg-trickle/actions/workflows/release.yml) for progress.
The release workflow runs these jobs in order:

```
preflight ─► s1-release ─► build-release ─► test-release ─┬─► qualification-heavy (7 parallel shards) ──┐
                                                          ├─► qualification-regular (7 parallel groups) ┼─► qualification (fan-in gate) ─┬─► publish-release
                                                          ├─► qualification-unsafe-asan ────────────────┤                                └─► publish-docker-arch ─► publish-docker
                                                          └─► qualification-field-regressions ──────────┘                                         │
                                                                                                                               publication-result ◄┘

successful Release completion ──► GHCR aliases + PGXN source archive
```

All four qualification lanes start concurrently once `build-release` and `test-release` pass (`scripts/release_qualification_plan.py` partitions the contract suites and shards `live-rag-100k`, `centroid-cost-matrix`, and `criterion-regression` across dedicated performance-isolated runners). The final lightweight `qualification` fan-in job downloads every per-job artifact (`merge-multiple: false`), verifies zero missing/unexpected/colliding/mixed-candidate evidence via `scripts/assemble_release_qualification.py`, deterministically merges the sharded measurements, writes candidate-bound `RELEASE-EVIDENCE.json` via `scripts/release_evidence.py`, revalidates the ASan log, and emits a timing/critical-path summary.

The release workflow's `publish-release` and `publish-docker-arch` jobs both
require successful qualification. `publication-result` fails the workflow if
any required stage failed, was cancelled, or was skipped. Its successful
completion triggers the GHCR and PGXN workflows, which check out the exact tag
commit. A failed, skipped, or cancelled qualification therefore cannot
promote any official release channel.

#### PGXN source delivery and recovery

PGXN uses `scripts/package_pgxn.py` from the workflow revision. The archive
contains the tagged source, Cargo lockfile, build inputs, the release's
install catalog, applicable migrations and the PGXN Makefile. The installer
uses the same versioned SQL as the platform packages. A plain `git archive`
omits required build inputs and may include future migrations.

For the failed v0.109.0 upload only, after publication authorization, run
`gh workflow run pgxn-recovery.yml --ref main`. This input-free dispatch
checks the original successful Release attempt, the tagged commit and the
reviewed ZIP digest. It cannot rebuild the GitHub release or push images.
Record the source SHA, workflow SHA and ZIP SHA-256 separately in #1668.

Both paths run the archive and boundary checks before upload. A matching
public archive needs no upload. If a digest differs, stop and investigate.
After publication verify the distribution page, download the public ZIP,
compare its SHA-256 and smoke-test `pgxn install ./pg_trickle-<version>.zip`
against PostgreSQL 18.

### 7. Make the GHCR package public (first release only)

When a package is pushed to GHCR for the first time it is **private** by
default. Because this is an open-source project, packages linked to the
public repository inherit public visibility — but you must make the package
public once to unlock that:

1. Go to **github.com/⟨owner⟩ → Packages → pg_trickle-ext**
2. Click **Package settings**
3. Scroll to **Danger Zone** → **Change package visibility** → set to **Public**

After that first change:
- All future pushes keep the package public automatically
- Unauthenticated `docker pull ghcr.io/trickle-labs/pg_trickle-ext:...` works
- Storage and bandwidth are free (GHCR open-source advantage)
- The package page shows the README, linked repository, license, and
  description from the OCI labels

### 8. Verify the release

Once both workflows complete:

- [ ] Check the [GitHub Releases](https://github.com/trickle-labs/pg-trickle/releases) page for the new release
- [ ] Verify the four supported platform archives are attached: Linux amd64/arm64 and macOS Apple Silicon (`.tar.gz`), plus Windows amd64 (`.zip`)
- [ ] Verify `SHA256SUMS.txt` is present
- [ ] Verify `RELEASE-EVIDENCE.json` reports the test tier for each artifact
- [ ] Verify the extension image is available at `ghcr.io/trickle-labs/pg_trickle-ext:<version>`
- [ ] Verify the PGXN upload succeeded: `pgxn info pg_trickle` should show the new version
- [ ] Optionally verify the extension image layout:

```bash
docker pull ghcr.io/trickle-labs/pg_trickle-ext:<version>
ID=$(docker create ghcr.io/trickle-labs/pg_trickle-ext:<version>)
docker cp "$ID:/lib/" /tmp/ext-lib/
docker cp "$ID:/share/" /tmp/ext-share/
docker rm "$ID"
ls -la /tmp/ext-lib/ /tmp/ext-share/extension/
```

---

## Post-Release Checklist

Complete these steps immediately after a release tag has been pushed and both the Release and PGXN workflows have finished successfully.

- [ ] Verify the public release and tracker record. If it is already qualified, use its authorized publication-only process and do not repeat qualification.
- [ ] **Create a task-scoped branch from verified remote `main`.** Keep unrelated work and pre-existing local files intact.
- [ ] Advance `Cargo.toml`, the workspace entry in `Cargo.lock`, both `META.json` versions and applicable generated development manifests.
- [ ] **Reconcile the completed plan; do not delete its historical record.** Add the next plan and update `ROADMAP.md`, `plans/PLAN.md` and the generated plans index.
- [ ] **Add a new `## [Unreleased]` section** above the just-published changelog entry.
- [ ] Create `sql/pg_trickle--<released>--<next>.sql` using the established empty migration convention when no reviewed catalog change requires SQL.
- [ ] Initialize `sql/archive/pg_trickle--<next>.sql` from the actual published `<released>` catalog and verify byte identity; do not incorporate deferred SQL.
- [ ] Update development defaults in `justfile`, `Dockerfile.ghcr`, the S1 candidate image and the upgrade E2E image. Keep installation examples, published image tags and dbt pins on the latest available release.
- [ ] Keep CI upgrade discovery working and preserve version-specific historical release contracts and evidence.
- [ ] Keep unpublished migrations beyond the current target in `sql/deferred/`. pgrx packages active files from the top-level `sql/` directory.
- [ ] Regenerate/check catalog and capability artifacts, build the package, and compare fresh-install and upgraded catalog manifests. Keep test-only hooks and deferred APIs out of the package.
- [ ] Run applicable formatting, lint, docs, version-sync, unit, integration, DVM, script and installed-extension checks before the draft PR.
- [ ] **Open a draft PR** against `main` with a task-specific branch and current release/validation evidence.

---

## Preparing for the Next Release (Pre-Work Checklist)

Use this checklist at the start of each new release milestone to ensure the repository is properly set up before development begins. This maps directly to what `just check-version-sync` verifies.

| File / target | Action | `check-version-sync` check |
|---------------|--------|---------------------------|
| `Cargo.toml`, `Cargo.lock` | current development package and workspace package versions = `<next>` | canonical and locked workspace version |
| `META.json` | both `"version"` fields set to `<next>` | PGXN manifest |
| `CHANGELOG.md` | `## [Unreleased]` section present | (manual hygiene) |
| `sql/pg_trickle--<prev>--<next>.sql` | stub file exists | upgrade SQL exists |
| `sql/archive/pg_trickle--<next>.sql` | exact copy of the published `<prev>` install catalog | archive SQL exists |
| `.github/workflows/ci.yml` | upgrade matrix remains auto-discovered from SQL paths | no stale hard-coded target |
| `justfile` | `build-upgrade-image` and `test-upgrade` `to` defaults = `<next>` | justfile defaults |
| `Dockerfile.ghcr`, `tests/Dockerfile.e2e-upgrade`, `benchmarks/s1/Dockerfile` | development version defaults = `<next>` | current build inputs |
| `tests/release/v<minor>-admission-examples.json`, capability manifest and SQL API policy | generated artifacts target `<next>` and its archived catalog | manifest synchronization |
| Public installation docs and release-specific workflow contracts | latest published version stays `<prev>`; historical contracts remain pinned | no unavailable package claims |

Quick-verify with:

```bash
just check-version-sync
# Should print: All version references are in sync.
```

---

## Release Artifacts

Each release produces:

| Artifact | Description |
|----------|-------------|
| `pg_trickle-<ver>-pg18-linux-amd64.tar.gz` | Extension files for Linux x86_64 |
| `pg_trickle-<ver>-pg18-macos-arm64.tar.gz` | Extension files for macOS Apple Silicon |
| `pg_trickle-<ver>-pg18-windows-amd64.zip`  | Extension files for Windows x64 |
| `SHA256SUMS.txt` | SHA-256 checksums for all archives |
| `ghcr.io/trickle-labs/pg_trickle-ext:<ver>` | CNPG extension image for Image Volumes (amd64 + arm64) |

### Installing from an archive

```bash
tar xzf pg_trickle-<version>-pg18-linux-amd64.tar.gz
cd pg_trickle-<version>-pg18-linux-amd64

sudo cp lib/*.so "$(pg_config --pkglibdir)/"
sudo cp extension/*.control extension/*.sql "$(pg_config --sharedir)/extension/"
```

Then add to `postgresql.conf` and restart:

```
shared_preload_libraries = 'pg_trickle'
```

See [Installation](installation.md) for full installation details.

## Pre-releases

Tags containing `-rc`, `-beta`, or `-alpha` (e.g., `v0.3.0-rc.1`) are
automatically marked as pre-releases on GitHub. Pre-release extension images are
tagged but do **not** update the `latest` tag.

## Hotfix Releases

For urgent fixes on an older release:

```bash
# Branch from the tag
git checkout -b hotfix/v0.2.1 v0.2.0

# Apply fix, bump version to 0.2.1
git commit -am "fix: ..."
git push origin hotfix/v0.2.1

# Tag from the branch (CI will still run the release workflow)
git tag -a v0.2.1 -m "Release v0.2.1"
git push origin v0.2.1
```

## Files to Update for Each Release

Every release requires manual updates to the files below. Missing any of them leads to version skew between the code, the docs, and the packages.

| File | What to change | Why |
|------|----------------|-----|
| `Cargo.toml` | `version = "x.y.z"` field | The canonical version source. pgrx reads this at build time and substitutes it into `pg_trickle.control` via `@CARGO_VERSION@`. The git tag must match. |
| `META.json` | Both `"version"` fields (top-level and inside `"provides"`) | The PGXN package manifest. The `pgxn.yml` workflow uploads this file as part of the source archive; a stale version here means the wrong version appears on pgxn.org. |
| `CHANGELOG.md` | Rename `## [Unreleased]` → `## [x.y.z] — YYYY-MM-DD`; add a new empty `## [Unreleased]` at the top | Keeps the public changelog accurate and gives downstream users a dated record of changes. |
| `ROADMAP.md` | Update the preamble's latest-release/current-milestone lines; mark the released milestone done; advance the "We are here" pointer to the next milestone | Keeps the forward-looking plan aligned with reality. Leaves no confusion about what just shipped versus what is next. |
| `README.md` | Update test-count line (`~N unit tests + M E2E tests`) if test counts changed significantly | The README is the first thing users read; stale numbers erode trust. |
| `INSTALL.md` | Update any version numbers in install commands or example URLs | Users copy-paste installation commands; stale versions cause failures. |
| `docs/UPGRADING.md` | Add the new version-specific migration notes and extend the supported upgrade-path table | Documents exactly what `ALTER EXTENSION ... UPDATE` will do and which chains are supported. |
| `sql/pg_trickle--<old>--<new>.sql` | Add or update the hand-authored upgrade script for every SQL-surface change (new objects, changed signatures, changed defaults, view changes). **Also carry forward all functions/views/tables added in previous releases — the upgrade script is cumulative.** | `ALTER EXTENSION ... UPDATE` only applies what is explicitly scripted; function defaults and signatures stored in `pg_proc` do not update themselves. Omitting a function that existed in `<old>` but is expected in `<new>` will break user upgrades. |
| `sql/archive/pg_trickle--<new>.sql` | Regenerate and commit the full-install SQL baseline for the new version. **This file was created as a placeholder copy of `<prev>` at the start of the development cycle — it must be replaced with the actual generated SQL before tagging.** Run `cargo pgrx schema` (or the equivalent `just` target) to produce the final schema, then overwrite the placeholder. | Future upgrade-completeness checks and upgrade E2E tests need an exact baseline for the released version. A stale placeholder from the start of the cycle will cause spurious failures. |
| `.github/workflows/ci.yml`, `justfile`, `tests/build_e2e_upgrade_image.sh`, `tests/Dockerfile.e2e-upgrade` | Advance the upgrade-check chain and default upgrade-E2E target version to the new release | Prevents release automation and local upgrade validation from getting stuck on the previous version after a new migration hop is added. |
| `pg_trickle.control` | **No manual edit needed** — `default_version` is set to `'@CARGO_VERSION@'` and pgrx substitutes it at build time. Verify the substitution in the built artifact. | Ensures the SQL `CREATE EXTENSION` command installs the right version. |

> **CRITICAL:** After updating `sql/pg_trickle--<old>--<new>.sql`, always run
> `just check-upgrade-all` to verify that the upgrade script is complete. This
> checks not just the immediate hop to the new version, but the entire upgrade
> chain from v0.1.3 onwards. If the check fails (e.g. "ERROR: 3 new function(s)
> missing"), it means the upgrade script is missing one or more SQL objects that
> users will expect to have after upgrading. Fix all failures before tagging.

### Checklist summary

```
[ ] Cargo.toml — version bumped
[ ] META.json — both "version" fields updated to match
[ ] CHANGELOG.md — [Unreleased] renamed to [x.y.z] with date; new empty [Unreleased] added
[ ] ROADMAP.md — preamble updated; released milestone marked done
[ ] README.md — test counts current (if materially changed)
[ ] INSTALL.md — version references current
[ ] docs/UPGRADING.md — latest migration notes and supported chains added
[ ] sql/pg_trickle--<old>--<new>.sql — covers every SQL-surface change AND carries forward all previous release functions
[ ] sql/archive/pg_trickle--<new>.sql — regenerated from final schema and committed (replaces the dev-cycle placeholder)
[ ] just check-upgrade-all — all upgrade steps pass completeness checks (not just the one-step hop)
[ ] Upgrade automation defaults — CI/local upgrade checks and E2E target the new version
[ ] just check-version-sync — all version references in sync
[ ] All CI checks on main have passed (verify the last run on the version-bump commit succeeded)
[ ] git tag matches Cargo.toml version
```

---

## Troubleshooting

### Release workflow failed

Go to the [Actions tab](https://github.com/trickle-labs/pg-trickle/actions/workflows/release.yml) and identify
which job failed. Then follow the appropriate recovery path below.

#### Option A: Re-run (transient failure)

If the failure is transient — network timeout, registry hiccup, runner
issue — you can re-run without changing anything:

1. Open the failed workflow run in the **Actions** tab
2. Click **Re-run all jobs** (or re-run just the failed job)

This works because the `v*` tag still points to the same commit, and the
workflow uses `cancel-in-progress: false` so a re-run won't be cancelled.

#### Option B: Fix code and re-tag

If the failure is a real build or code issue:

```bash
# 1. Delete the remote tag
git push origin :refs/tags/v0.2.0

# 2. Delete the local tag
git tag -d v0.2.0

# 3. Fix the issue, commit, and push
git add <files>
git commit -m "fix: ..."
git push origin main

# 4. Re-tag on the new commit and push
git tag -a v0.2.0 -m "Release v0.2.0"
git push origin v0.2.0
```

This triggers a fresh release workflow run.

#### Option C: Clean up a partial GitHub Release

If the workflow created a draft or partial Release before failing:

1. Go to **Releases** in the repository
2. Delete the broken release (this does **not** delete the tag)
3. Then follow Option A or Option B above

### Upgrade script completeness check failed

If `just check-upgrade-all` reports errors like `"ERROR: X new function(s) missing
from upgrade script"`, it means the upgrade SQL script is incomplete:

```bash
# 1. Look at the error — it tells you exactly what's missing
just check-upgrade-all  # e.g. "ERROR: 3 new function(s) missing from upgrade script:
                        #        - pgtrickle.\"explain_refresh_mode\"
                        #        - pgtrickle.\"fuse_status\"
                        #        - pgtrickle.\"reset_fuse\""

# 2. Find where those objects are defined in the previous release
#    (they should already exist in sql/archive/pg_trickle--<prev>.sql)
grep -n "CREATE.*FUNCTION.*explain_refresh_mode" sql/archive/pg_trickle--*.sql

# 3. Copy the function definitions (CREATE OR REPLACE FUNCTION) to the
#    upgrade script you're fixing. They should go into:
#    sql/pg_trickle--<old>--<new>.sql
#    
#    Typically, carry-forward functions are grouped in their own section
#    at the top of the upgrade script with a comment explaining they're
#    from a prior release.

# 4. Re-run the check to verify it passes
just check-upgrade-all
```

**Why this happens:** When a new release (e.g. v0.11.0) adds SQL functions, those
functions must be explicitly included in all subsequent upgrade scripts. The upgrade
script is the ground truth — PostgreSQL only applies what is listed in the `.sql` file.
If you skip a function that users expect, their upgraded extension will be missing
that object.

#### Common failure causes

| Symptom | Cause | Fix |
|---------|-------|-----|
| Version mismatch error | `Cargo.toml` version doesn't match the git tag | Run `just check-version-sync`, fix any skew, commit, delete tag, re-tag (Option B) |
| Build failure | Compilation error in release profile | Fix on `main`, re-tag (Option B) |
| Docker push failed | Missing permissions | Verify `packages: write` is in the workflow and `GITHUB_TOKEN` has GHCR access, then re-run (Option A) |
| Smoke test failed | Extension doesn't load in PostgreSQL | Fix the issue, re-tag (Option B) |
| PGXN upload failed | Missing `PGXN_USERNAME` / `PGXN_PASSWORD` secrets, or `META.json` version not updated | Add the secrets in repository settings; check the tag, archive and publication status before attempting recovery. Follow the v0.109.0 procedure above for that release |
| `just check-upgrade-all` reports missing functions/views | Upgrade script is incomplete — new objects from prior releases not carried forward | See "Upgrade script completeness check failed" above for recovery steps |
| Rate limited | GitHub API or GHCR throttling | Wait a few minutes, then re-run (Option A) |

### Yanking a release

If a release has a critical issue:

1. Mark it as pre-release on the GitHub Releases page (uncheck "Set as the latest release")
2. Add a warning to the release notes
3. Publish a patch release with the fix


### Targeted recovery for missing packages, instrumented ASan, and incomplete original evidence (#1814)

The v2 targeted recovery framework (`.github/workflows/release-qualification-recovery.yml`
and `scripts/qualification_recovery.py`) supports recovering future release
campaigns when a required platform package, instrumented ASan evidence, or the
original aggregate `RELEASE-EVIDENCE.json` is unavailable. Historical `v0.110.0`
v1 contracts and already-published releases remain immutable and read-only
compatible via `load_any_recovery_contract`.

#### Supported vs. unsupported scenarios

| Scenario | Status | Notes |
| --- | --- | --- |
| Missing `linux-amd64`, `linux-arm64`, `macos-arm64`, or `windows-amd64` package with unchanged source | Supported | Requires explicit `missing_platforms` and `allowed_stages` entry (`action: "rerun"`); original artifact must be absent or expired (for `missing_or_expired_evidence`). |
| Interrupted native build (`runner_cancellation_or_infra_interruption`) | Supported | Original attempt build job must be uniquely observed with `conclusion: "cancelled"` and `steps: []`. |
| Instrumented `unsafe-asan` lane interrupted by infrastructure | Supported | Runs in dedicated `rerun-unsafe-asan` worker with `tests/Dockerfile.e2e-asan`, `--features pg18,e2e-unsafe-test-hooks`, case gate, image inspect, and `verify-asan`. |
| Incomplete or absent original `RELEASE-EVIDENCE.json` | Supported (only with complete recovery) | Requires `original_evidence_state: "incomplete"` and `incomplete_original_evidence`; never fabricates a historical `RELEASE-EVIDENCE.json`. |
| Real ASan/LSan/UBSan finding or test failure | **Blocked** | Classified as `security_failure` or `correctness_failure`; non-recoverable even if authorized. |
| Replacing an existing live release package artifact | **Blocked** | Refused by `verify_contract_source_metadata`, `verify_missing_native_jobs`, and `finalize_acceptance`. |
| Transferring results across changed commits or build inputs | **Blocked** | Conservative invalidation requires rerunning all affected stages under explicit authority or running fresh qualification. |
| Recovery authorization granting publication authority | **Blocked** | `allows_publication` must always be `false`; publication requires a separate, explicit admin publication approval contract. |
| Recursive recovery chaining (`parent_recovery_run_id`) | **Blocked** | Always recover directly from the original `release.yml` run. |

#### Conservative dependency and invalidation matrix

This matrix matches `INVALIDATION_MATRIX` and `compute_invalidation_closure()`
in `scripts/qualification_recovery.py`:

| Triggering change | Invalidated obligations (must rerun or block) | Eligible for reuse (only with verified evidence) | Fresh qualification required if unauthorized? |
| --- | --- | --- | --- |
| `build_input_changed` (`allows_package_rebuild: true`) | All 4 packages, both CNPG payloads, all runtime/heavy/regular/field/smoke/install/upgrade suites, `unsafe-asan`, `criterion-diff-operators`, `criterion-refresh-bench`, `criterion-regression`, `s1-release`, final evidence | None | Yes |
| `missing_or_changed_linux-amd64` | `package-linux-amd64`, `cnpg-linux-amd64`, all `linux-amd64` suites, `unsafe-asan`, `criterion-diff-operators`, `criterion-refresh-bench`, `criterion-regression`, final evidence | `package-linux-arm64`, `package-macos-arm64`, `package-windows-amd64`, `cnpg-linux-arm64`, `s1-release` | Yes |
| `missing_or_changed_linux-arm64` | `package-linux-arm64`, `cnpg-linux-arm64`, `s1-release`, final evidence | `package-linux-amd64`, `package-macos-arm64`, `package-windows-amd64`, `cnpg-linux-amd64`, all `linux-amd64` suites, `unsafe-asan`, Criterion | Yes |
| `missing_or_changed_macos-arm64` | `package-macos-arm64`, final evidence | All Linux packages, CNPG, runtime suites, `unsafe-asan`, Criterion, `s1-release`, `package-windows-amd64` | No (if explicitly authorized) |
| `missing_or_changed_windows-amd64` | `package-windows-amd64`, final evidence | All Linux packages, CNPG, runtime suites, `unsafe-asan`, Criterion, `s1-release`, `package-macos-arm64` | No (if explicitly authorized) |
| `candidate_commit_changed` | All evidence | None | Yes |

#### Missing-platform-package recovery

1. List the unpinned missing platform(s) in `missing_platforms` (disjoint from
   `packages`, never combined with `allows_package_rebuild: true`).
2. Add an `allowed_stages` entry for `package-<platform>` with `action: "rerun"`,
   `failure_category` set to `runner_cancellation_or_infra_interruption` or
   `missing_or_expired_evidence`, and a factual `reason`.
3. `native-package` checks out the frozen `runtime_candidate_commit` on the
   matching native runner (`ubuntu-24.04`, `ubuntu-24.04-arm`, `macos-15`, or
   `windows-2022`), verifies architecture, runs the ordinary `cargo pgrx package`
   and ANN payload checks, and emits `recovered-package.json` alongside the
   archive (`publication_eligible: false`).
4. `verify-recovered-package` verifies the wrapper archive, embedded
   `release-candidate.json`, payload manifest, absence of `deferred`/`.orig`
   files, native architecture, CNPG payload count (for Linux), and distinct
   recovery run/attempt/tooling identities.
5. `cnpg-build` consumes either the pinned original Linux package or the
   explicitly verified recovered Linux package record; CNPG builds can never
   substitute for platform package recovery.

#### Instrumented ASan recovery

`rerun-unsafe-asan` checks out the frozen candidate, builds
`tests/Dockerfile.e2e-asan`, records `image-inspect.json`, runs
`e2e_unsafe_boundary_tests` with `--features pg18,e2e-unsafe-test-hooks`,
invokes the versioned release gate `--unsafe-asan-log`, and runs
`scripts/qualification_recovery.py verify-asan`.

`verify-asan` requires: immutable `sha256:` image ID matching inspect,
`instrumented: true`, required features `pg18` and `e2e-unsafe-test-hooks`,
non-empty build log with sanitizer markers, exact SHA-256 bindings for both
logs, `exit_code: 0`, zero sanitizer error signatures in `workloads.log`, zero
failed or ignored mandatory cases, and complete declared case coverage.
`classify_unsafe_asan_failure` classifies sanitizer findings as
`security_failure` and test failures as `correctness_failure` (both
non-recoverable).

#### Incomplete original evidence, finalization, and Criterion reconciliation

When the original campaign lacks a complete candidate-bound
`RELEASE-EVIDENCE.json`, the v2 recovery contract sets:

```json
{
  "original_evidence_state": "incomplete",
  "incomplete_original_evidence": {
    "reason": "Synthetic fixture: original campaign cancelled before aggregate evidence.",
    "original_aggregate_status": "missing",
    "required_missing_stages": ["package-macos-arm64", "unsafe-asan", "criterion-diff-operators", "criterion-refresh-bench"],
    "reusable_original_stages": []
  }
}
```

- Every stage in `required_missing_stages` must be explicitly authorized in
  `allowed_stages` with `action: "rerun"` and counted against
  `authorization.max_total_stage_runs`.
- When `original_aggregate_status == "missing"`, `evidence_artifacts` must not
  contain a fabricated `aggregate-evidence` entry.
- Criterion execution shards are reconciled against
  `release_qualification_plan.get_suite_shards("criterion-regression")` (not
  `required_shards`), bench binary names (`diff_operators`, `refresh_bench`)
  are checked against `builds.binaries` and separated from measured benchmark
  labels, raw archive paths normalize `qualification-logs/` prefixes while
  rejecting ambiguity or conflicts, and `diagnostic_warnings` are preserved
  verbatim.
- The `finalize` job runs `scripts/qualification_recovery.py finalize` and
  uploads `${artifact_prefix}-acceptance` containing
  `QUALIFICATION-RECOVERY-ACCEPTANCE.json` **only** when `finalize` exits 0
  with `overall_verdict: "accepted"`. On blocked or failed finalization, any
  partial acceptance file is removed and only a non-acceptance diagnostic is
  retained.
- All recovery workflow jobs retain strictly read-only permissions.

#### Publication consumer compatibility

`scripts/publish_qualified_release.py` and
`.github/workflows/release-publish-qualified.yml` consume recovered v2
acceptance records through:

- `qualification.evidence: { "status": "unavailable", "original_aggregate_status": "...", "reason": "..." }`
  (allowed only when `final_acceptance.kind == "recovery"` and
  `recovery_records` is non-empty, with `original_evidence_state: "incomplete"`
  and `null` original aggregate pins in `binds_to`).
- `packages[].origin: "recovered"` bound to an approved recovery workflow
  `run_id` and `run_attempt`, matching `missing_platforms` in the recovery
  contract and the verified wrapper containing `recovered-package.json`.
- `verify-evidence-v2` and `stage-github-release-v2` accept an omitted
  `--evidence-zip` only when `qualification.evidence.status == "unavailable"`,
  never fabricating `RELEASE-EVIDENCE.json` or
  `qualification-evidence.tar.gz`, and staging `QUALIFICATION-RECOVERY-<run_id>.json`
  and `QUALIFICATION-RECOVERY-EVIDENCE-<run_id>.zip` instead.
- A valid recovery acceptance **never** authorizes publication; separate,
  explicit admin publication authorization in `publication-contract-v2` remains
  mandatory.

#### Representative recovery contract fixture (hypothetical — not production evidence)

The schema in `tests/release/schemas/qualification-recovery-contract-v2.schema.json`
accepts contracts of the following form (all IDs and hashes below are
placeholders for documentation only):

```json
{
  "schema_version": 2,
  "release_version": "0.999.0",
  "runtime_candidate_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "intended_release_commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "recovery_tooling_commit": "cccccccccccccccccccccccccccccccccccccccc",
  "missing_platforms": ["macos-arm64"],
  "original_evidence_state": "incomplete",
  "incomplete_original_evidence": {
    "reason": "Hypothetical fixture: Build (macos-arm64) cancelled before any step.",
    "original_aggregate_status": "missing",
    "required_missing_stages": ["package-macos-arm64", "unsafe-asan"],
    "reusable_original_stages": []
  },
  "authorization": {
    "preserves_runtime_candidate": true,
    "allows_publication": false,
    "allows_new_test_execution": true,
    "allows_criterion_reexecution": false,
    "allows_package_rebuild": false,
    "max_recovery_attempts": 2,
    "max_total_stage_runs": 2
  }
}
```

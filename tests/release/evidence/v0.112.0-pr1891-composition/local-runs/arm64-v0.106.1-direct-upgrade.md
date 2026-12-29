# ARM64 v0.106.1 to v0.111.0 upgrade qualification

Candidate: runtime/test commit `e5a5df3ad8363e55d1bde41887fe1ea50b162779`, base
`2e377eebfa3f510d3ffde0b08761b8f6b8f101f1`. PostgreSQL 18.7, development
package 0.111.0, native Linux ARM64.

## Corrected full run

The fresh local upgrade image used a unique task-owned tag and the standard
repository builder, with Docker's amd64 default platform unset:

```sh
env -u DOCKER_DEFAULT_PLATFORM PGS_UPGRADE_IMAGE=pg_trickle_upgrade_e2e_pr1891_arm64_20261229:latest tests/build_e2e_upgrade_image.sh 0.106.1 0.111.0
```

Image ID: `sha256:de1cfc1cbcfe2d46f5b501fdd0f7b63eba8cd8d8f61a5c69a1a366cfb7cbd56b`.
It was built from base E2E image
`sha256:5f96b75dde55c47f1b22a5658c53a65fbd6501806358027ea29b281460b8d33e`.
The installed library hash in the upgrade image is
`e7d0de692b07353d91549d6d7bc1975a1972fed32d94df7cb35ff49ba0569b06`, matching
the exact ARM64 candidate library recorded by Tier B run 52539653876.

Full suite command:

```sh
env -u DOCKER_DEFAULT_PLATFORM DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock PGS_E2E_IMAGE=pg_trickle_upgrade_e2e_pr1891_arm64_20261229:latest PGS_UPGRADE_FROM=0.106.1 PGS_UPGRADE_TO=0.111.0 scripts/run_e2e_tests.sh --test e2e_upgrade_tests --run-ignored all --retries 0 --no-fail-fast
```

Harness run ID: `full-e2e-11233-1798558416`. Nextest run ID:
`56b21129-b322-4331-9830-deb5bb52fdc5`. Result: 47/47 passed, zero
failures, retries, skips, or exclusions.

## Preserved failed attempts and diagnosis

The first ARM64 full attempt remains a failed attempt: 27/47, zero skips, with
database-backed tests failing because Testcontainers tried to pull the local
tag `pg_trickle_upgrade_e2e_e5_arm64:latest`. Its original image digest and
failure details are in
[`failed-attempts/arm64-v0.106.1-upgrade-image-resolution.md](../failed-attempts/arm64-v0.106.1-upgrade-image-resolution.md).

A sandboxed focused diagnostic (Nextest
`4cec2d02-7953-4317-b570-1f863d800108`) could not access Docker's socket and
failed before container startup. A host-executed focused diagnostic with only
`DOCKER_HOST` set (Nextest `c7784af6-f5a4-47cf-9151-c42639375eb7`) reached
the daemon but reproduced the local-image pull denial while the inherited
`DOCKER_DEFAULT_PLATFORM=linux/amd64` selected an architecture absent from
the ARM64-only tag. After building a native tag with that override unset, the
focused witness passed 1/1 (Nextest
`41ea2ed5-adf2-4111-8a0c-f190665ab56e`), followed by the full 47/47 run
above. These diagnostic attempts remain separate from the full-suite
qualification count.

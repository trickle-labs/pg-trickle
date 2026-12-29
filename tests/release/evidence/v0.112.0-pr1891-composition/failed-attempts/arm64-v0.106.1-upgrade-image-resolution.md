# Local ARM64 v0.106.1 upgrade image-resolution failure

The exact candidate ARM64 package from Tier B run `52539653876` was verified
for candidate `e5a5df3ad8363e55d1bde41887fe1ea50b162779` and PostgreSQL 18.7.
The ARM64 upgrade image built from it has digest
`sha256:1859de229cd268d59ed6f5df80f3c0f530de4fe75b2dab9138160b6d118ae2b2`.

The zero-retry full `e2e_upgrade_tests` run with
`PGS_E2E_IMAGE=pg_trickle_upgrade_e2e_e5_arm64:latest`,
`PGS_UPGRADE_FROM=0.106.1`, and `PGS_UPGRADE_TO=0.111.0` failed 27/47 cases
with zero skips. The focused diagnostic
`test_upgrade_catalog_schema_stability` failed at container startup with
Testcontainers `PullImage` denied for the local-only image tag
`pg_trickle_upgrade_e2e_e5_arm64:latest`. This is image visibility/pull
failure, not an observed SQL or upgrade assertion failure. The attempt is
retained and is not counted as passing upgrade evidence.

The complete v0.106.1→0.111.0 upgrade binary passed locally on AMD64 (47/47,
zero skips/retries). The exact-candidate Tier B workflow separately passed
all TimescaleDB direct/chained upgrade-order witnesses on both AMD64 and ARM64.

The corrected native ARM64 run later passed the full binary with 47/47 and
zero skips or retries. See
[`local-runs/arm64-v0.106.1-direct-upgrade.md](../local-runs/arm64-v0.106.1-direct-upgrade.md).
The failed first attempt remains unchanged evidence; it is not silently
converted into a pass.

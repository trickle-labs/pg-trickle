# Retained unsuccessful attempts

These attempts are preserved as context and are not qualification evidence.

1. The initial ARM64 image build used `pg_trickle_builder:pg18`, which Docker
   identified as `linux/amd64`. The build finished but emitted
   `InvalidBaseImagePlatform`; its image ID was
   `sha256:127b4f1522aa2420221869fa2f535ee826de9c6ba4029866c1d8b2b36763ffff`.
   It was not used. The candidate was rebuilt with the verified ARM64
   task-scoped builder `sha256:bc797d3431a37e1ccd3675c9b9496930682d3e668b8e7f57cdc7f862abb7635f`.
2. The first installed-test invocation set `PGS_E2E_IMAGE` but did not provide
   `PGT_FULL_E2E_PORT`. Testcontainers attempted to pull the local task-scoped
   image name and failed with `pull access denied` before assertions ran. The
   rerun used a manually started, uniquely named container and the harness's
   external-port mode; its raw successful output is in the parent directory.
3. A PostgreSQL readiness check had a shell-quoting error and reported
   `column "timescaledb" does not exist`. The corrected query verified
   PostgreSQL 18.7 and the installed pg_trickle extension. This was setup
   inspection, not a test run.
4. Before host execution, `just test-unit` ran 2,873 tests with 2,868 passes
   and five metrics-server failures because the sandbox denied local socket
   binding. The authorized host rerun passed all 2,873 tests. Likewise, the
   sandbox Python run hit missing Python 3.10+ APIs and `/dev/fd` restrictions;
   the host run with the configured Python completed with 676 passes and one
   skip.
5. The first native retention regression run selected 33 tests: 24 passed,
   while nine cases that start dedicated containers failed before assertions
   because `PGS_E2E_PLATFORM=linux/arm64` was omitted. The original output is
   retained as `../native-retention.log`. Rerunning only those nine tests with
   the explicit ARM64 platform passed all nine; output is retained as
   `../native-retention-platform-rerun.log`.
6. The first production-package catalog query joined `pg_proc` and
   `pg_namespace` with a nonexistent `USING (pronamespace)` column. The
   corrected `ON n.oid=p.pronamespace` query verified PostgreSQL 18.7,
   extension 0.111.0 and zero test-named extension functions.

# Stage B1 focused ARM64 protected-reconciliation witness

This record covers one Stage B1 test-hook witness on the reconciled PR #1889
candidate. It is development evidence and does not complete Stage B1 or permit
public retention activation.

This record is specific to the cutoff-oracle test source listed below. A
follow-up deterministic source-DML and `drop_chunks()` lock witness is retained
separately at
[`v0.112.0-stageb1-locks-baee8e8`](../v0.112.0-stageb1-locks-baee8e8/README.md).

## Revision and build provenance

- Examined base: 2e377eebfa3f510d3ffde0b08761b8f6b8f101f1 (main after PR #1884).
- Runtime source: 9a4ba317caa2d61dfaebf49b90a00a808786341d.
- Test source and candidate head: 67f450660666749f7899f28b01d38ebe66900866.
- Previous PR head before reconciliation: c654c7d8f53f00da2e5498dab0f174c2f7f96c52.
- Host: macOS arm64; containers: linux/arm64.
- PostgreSQL: 18.7. Development package version: 0.111.0.
- Test build feature: e2e-unsafe-test-hooks. This package is not production-package evidence.
- Feature-hook builder image at build time: linux/arm64,
  sha256:bc797d3431a37e1ccd3675c9b9496930682d3e668b8e7f57cdc7f862abb7635f.
- Feature-hook extension image: sha256:74d379f4ffb786a302d7dafa2bc1f57d1ffd5c84c3e93af2ba43a678877aeb03.
- Installed pg_trickle.so SHA-256:
  abb8891e85ed57e3180db2eccc0dddc29cd9f694220a266db82843e09638c3b1.
- Installed extension SQL SHA-256:
  6ede3c37bad11ea23083f9d6222d0c1a26bcd03cfc8f495c6da08d07644c179e.
- Normal package build used the immutable ARM64 builder image
  sha256:bc797d3431a37e1ccd3675c9b9496930682d3e668b8e7f57cdc7f862abb7635f
  under task-owned tag pg_trickle_b1_builder_arm64_bc797. The mutable shared
  pg_trickle_builder:pg18 tag was not changed by this task. At final
  examination, it resolved to linux/amd64 image
  sha256:bcd955f0be91920f9080d1efc4399dc5376341fd1db0fa175a96544545d5fd92,
  also tagged pg_trickle_1612:owner-builder-bcd955f0. I did not retag it;
  any restoration needs coordination with that image's owner.

| PostgreSQL / TimescaleDB | Task-scoped image ID | Pinned upstream image digest | Selected test |
|---|---|---|---:|
| 18.7 / 2.31.2 | sha256:773d4329ee7e736d49037109c360ae86adcf778f26429360c1b515ca3b32984f | sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e | 1 selected pass |
| 18.7 / 2.32.1 | sha256:58becddc99ee0c71cec40f060278e52046753d5f338ad59368ab4b4b70ade9ac | sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2 | 1 selected pass |
| 18.7 / 2.32.3 | sha256:8eafb07bf3cda3f21bcd422ad3b763d7572a9bc10b54619e6cc95239e4104f5f | sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067 | 1 selected pass |

Each run used the zero-retry filtered command below, with the task-scoped
container started separately and exposed through PGT_FULL_E2E_PORT. This uses
the harness's external-container mode and does not depend on pulling the local
task image by registry name.

    cargo nextest run --features pg18,e2e-unsafe-test-hooks --test e2e_timescaledb_sql_tests --run-ignored all -E 'test(test_timescaledb_protected_trim_reconciliation)' --retries 0 --no-fail-fast

| TimescaleDB | Nextest run ID | Outcome | Raw log |
|---|---|---|---|
| 2.31.2 | 03a22b78-3a9e-47e7-af64-a53ea9c3d69c | 1 selected pass; 13 other tests not selected | 2.31.2-pass.log |
| 2.32.1 | 7eb5ab55-d440-489d-93f0-655d32f9ebd9 | 1 selected pass; 13 other tests not selected | 2.32.1-pass.log |
| 2.32.3 | dc90ecd7-4c5c-4858-8bba-ddca54577784 | 1 selected pass; 13 other tests not selected | 2.32.3-pass.log |

The five warnings in each test build originate in installed PostgreSQL 18
headers compiled through pgrx. They are not represented as a zero-warning lint
result.

## What the witness establishes

The test freezes an independent expected result before calling the external
TimescaleDB drop_chunks operation. The expected table groups source rows at or
after the declared TIMESTAMPTZ cutoff into one-hour buckets. It compares
consumer output against that cutoff-defined table, as well as the current live
source query. This avoids using only post-removal live-source equality as the
TRIM oracle.

| Case in this fixture | Disposition |
|---|---|
| Slow consumer with a previous baseline and complete-group removed range | Qualified protected reconciliation for this exact fixture: protected reinitialization matched the cutoff-defined oracle. |
| Fast consumer whose range evidence does not prove a complete group | Protected recovery without retention certification; protected reinitialization matched the fixture oracle. |
| Consumer without a prior baseline | Protected recovery without retention certification; missing metadata was not treated as empty membership. |
| Incremental TRIM | Not selected or qualified. |
| Ordinary chunk rollover without source removal | Existing ordinary-refresh behavior remains separate; Stage B1 retention-specific rollover is not yet qualified by this witness. |
| Non-aligned or multiple removals; late historical writes; attach/reattach; replacement; compression or policy execution | Not yet qualified for retention. No activation is inferred from this fixture. |
| Unsupported dimension, grouping expression, or malformed range evidence | Explicitly rejected by the Stage A analytical checks; public hypertable retention entry points continue to reject all such requests. |
| Historical RETAIN and reconstruction | Explicitly outside Stage B1 and disabled at public entry points; separate PR 6 contract. |
| Uncertain capture continuity | Not yet qualified here; existing protected recovery or suspension must apply, and no retention certification is claimed. |
| Upstream-unavailable disposition | None was established by these selected cases. |

The test also checks per-consumer baseline promotion, READ COMMITTED reporting,
unchanged rows/frontier after a full transaction rollback, and later
differential maintenance after a live-range insert. It does not establish
CDC-buffer cleanup safety, downstream propagation, deterministic lock
interleavings, savepoint rollback, injected refresh failures, restart, restore,
upgrade, or public admission behavior.

## Attempts and limits

The successful records have zero nextest retries. The files in attempts/
preserve two nextest JSON reporter setup errors; both occurred before a test
started and are not test failures. An earlier Testcontainers attempt tried to
pull a task-local image name from Docker Hub and failed before test startup;
the exact stdout/stderr for that attempt was not retained. The subsequent
external-container runs above passed.

This is three selected ARM64 cases across three TimescaleDB versions. There is
no current-candidate AMD64 witness, native PostgreSQL selected witness, full
compatibility matrix, broad E2E result, lock-interleaving evidence, or
retention-specific restart/restore/upgrade qualification in this record.

## Normal package hook exclusion

A separate normal E2E package build used the same runtime source revision,
PostgreSQL 18.7 base image and immutable ARM64 builder above, with no
E2E_FEATURES build argument. Its task-scoped image is
pg_trickle_b1_prod_arm64_67f450_builderbc797,
sha256:d179966a634957c5721d699d0538e0d73a7cb5a2f504f1fb16d76ebe844c9566,
linux/arm64. The installed library SHA-256 is
1fa336b244632f780bda7aa7cd520d0975008b03d27a8e56c45cd3e1808bb885; the
extension SQL SHA-256 is
dac305420971d868486cd1df65e202df3a55d55bf6446d537d8e27b6ddaf6a7c.

The extension installed and loaded in a disposable PostgreSQL 18.7 container.
The generated SQL contained no hypertable TRIM test-hook names, and querying
pg_proc after installation returned zero functions with test in their name.
This verifies the test-hook boundary for this normal ARM64 package; it is not
the full frozen release package qualification.

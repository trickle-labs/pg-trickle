# Stage B1 protected source-lock witness

This record covers the focused installed-extension test at the exact test
source revision below. It qualifies two observed lock interleavings on three
ARM64 TimescaleDB versions; it does not complete Stage B1 or authorize public
retention activation.

## Revision and build provenance

- Examined base: `2e377eebfa3f510d3ffde0b08761b8f6b8f101f1` (main after PR #1884).
- Runtime source installed in the test containers: `9a4ba317caa2d61dfaebf49b90a00a808786341d`.
- Test source commit: `baee8e8b54f3af7fd85d76548845df4625cfee53`.
- Host: macOS arm64; test containers: linux/arm64.
- PostgreSQL: 18.7; development extension package version: 0.111.0.
- Test build feature: `e2e-unsafe-test-hooks`.
- Installed library SHA-256: `abb8891e85ed57e3180db2eccc0dddc29cd9f694220a266db82843e09638c3b1`.
- Installed extension SQL SHA-256: `6ede3c37bad11ea23083f9d6222d0c1a26bcd03cfc8f495c6da08d07644c179e`.
- Builder image: linux/arm64 `sha256:bc797d3431a37e1ccd3675c9b9496930682d3e668b8e7f57cdc7f862abb7635f`.

The TimescaleDB image IDs and pinned upstream digests are the same task-scoped
images listed in the [cutoff-oracle evidence](../v0.112.0-stageb1-arm64-67f450/README.md).

| PostgreSQL / TimescaleDB | Test image ID | Pinned upstream digest | Container ID | Nextest run ID | Outcome |
|---|---|---|---|---|---|
| 18.7 / 2.31.2 | `sha256:773d4329ee7e736d49037109c360ae86adcf778f26429360c1b515ca3b32984f` | `sha256:e3777b7d120cd448606f32b3e1fd020d9931c32f7a63f3d3dff51cb560b61d6e` | `eeda143a4692ba61a18c403ba49595a189e6125dcca03f7d15db9daf63a01a39` | `d2c491b5-dcf2-4e59-a690-d3a3924d1bb3` | 1 pass, 13 not selected |
| 18.7 / 2.32.1 | `sha256:58becddc99ee0c71cec40f060278e52046753d5f338ad59368ab4b4b70ade9ac` | `sha256:8168160432bbbbf89aa6147bb8cf3a6bdb292dad939b22927a60327bb6b067b2` | `596f9c924c3c36388054a43b9be7dbe38492a2a7d7431edbebd60e97daed6f8a` | `febff034-4aac-4cde-8569-4932ec6e911a` | 1 pass, 13 not selected |
| 18.7 / 2.32.3 | `sha256:8eafb07bf3cda3f21bcd422ad3b763d7572a9bc10b54619e6cc95239e4104f5f` | `sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067` | `22846ee880db4ff70f2ad68fb8ba0889350b13515fa6e6884bea15a099761f96` | `1d8f84bf-eaba-43da-b54e-21cd2e083b50` | 1 pass, 13 not selected |

Each run used this zero-retry command, with the task-scoped container selected
by `PGT_FULL_E2E_PORT` and `PGT_FULL_E2E_CONTAINER_ID`:

```text
cargo nextest run --no-capture --features pg18,e2e-unsafe-test-hooks --test e2e_timescaledb_sql_tests --run-ignored all -E 'test(test_timescaledb_protected_trim_reconciliation)' --retries 0 --no-fail-fast
```

The raw stdout/stderr is retained in the three version-specific logs. Each run
selected one test, passed once with zero retries, and left 13 other tests in
that binary unselected.

## Observed behavior

The test invokes the real internal refresh path after source removal and keeps
the transaction open while inspecting locks and starting concurrent
operations. Each version asserts the source root holds `AccessShareLock`,
`ShareLock` and `ShareUpdateExclusiveLock`. The existing refresh scan's
`ShareLock` means source DML is blocked even though the topology
`ShareUpdateExclusiveLock` mode alone is compatible with DML.

On each version, an INSERT requested `RowExclusiveLock` on
`public.readings`; `pg_stat_activity` identified the protected refresh PID as
its blocker. After the protected transaction committed, the INSERT completed
and the test observed exactly one additional CDC buffer row. Source DML
therefore waits through this protected refresh transaction and resumes
afterward.

The test then performs an external `drop_chunks()` before opening a second
protected refresh transaction. During that action, another `drop_chunks()`
requests `AccessExclusiveLock` on
`_timescaledb_internal._hyper_1_4_chunk`, a logical chunk in the source's
`pg_inherits` tree. The test asserts the lock mode and target, checks that the
protected PID blocks it, commits, and waits for the drop to complete.

The March 3 cutoff oracle is materialized before the corresponding external
drop and asserted nonempty. The reinitialized result is compared with that
reference using bidirectional `EXCEPT ALL`. A separate empty March 4
reference is frozen before the next removal, and the final protected result
is compared with it in both directions. This prevents post-removal live-source
equality from standing in for declared cutoff semantics.

This establishes only these DML and `drop_chunks()` interleavings for the
tested versions and ARM64 architecture. It does not qualify attachment,
reattachment, split/merge, columnstore/compression transitions, retention
policy jobs, capture-function replacement, concurrent consumer refresh,
lock timeout or cancellation behavior, CDC cleanup across frontiers, or
AMD64/native PostgreSQL operation. Earlier test revisions and their logs are
not used as final evidence. The initial incorrect expectation that DML would
finish before commit is preserved with its failure log in `attempts/`.

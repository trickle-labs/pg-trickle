# Scheduled generation storage contract

The scheduled experiment runs only in a disposable installed image. Shipping packages retain the release gate and the locked physical-table default.

## Eligibility

- Two logged, local PostgreSQL heaps built from keyed UNION ALL over ordinary trigger-captured sources. The physical engines stay empty and retain their OIDs, output row identity, dependency edges and signed CDC buffers.
- Contained fixture schemas ga and gb and their fixed source views. Eligible consumers use the read views in the graph experiment's supported DIFFERENTIAL trees. The view and selector are owned by the fixture administrator. Scheduled jobs check their recorded OIDs, owners and definitions before use. Publication rechecks the binding before commit. Stream owners need the documented view and selector privileges and receive no DDL privileges on storage. The containment scope assumes trusted administrator DDL.
- Native dynamic singleton jobs only, with parallel refresh mode set to `on`. The sequential and dry-run executors defer managed parents and graph consumers. Source writes normally schedule DIFFERENTIAL. A durable, administrator-issued FULL request selects the multi-transaction Shadow path. Consumers remain in the native DAG and advance through the actual signed buffer. The job's tick LSN and the build frontier are distinct. A generation publication commits only the complete source cuts the builder applied.
- At most two charged generations per upstream, including incomplete builds and retained old leaves. No third generation bypass. Unknown storage or identity drift stops construction. The budget admits this fixed small fixture. It is a reservation and sample of database storage, with WAL and transient files counted separately.
- Generation publication is atomic with changes, source frontier, history and a durable FULL receipt. An interrupted job can be retried only after reconciling its build. A visible receipt settles an uncertain acknowledgement without another publication. Ordinary differential data and frontier commit together.

## Unsupported operations

Physical snapshot and restore, manual refresh, reinitialization, alter and drop through the stream API are unsupported on managed anchors. The graph API rejects unsupported downstream query shapes, direct reads through the empty anchor and locked FULL fallback. Automatic conversion and direct application writes to managed storage are unsupported. The test does not support graph execution units such as fused chains, cyclic SCCs, or atomic and repeatable-read groups. It excludes IMMEDIATE, retention windows, physical replication, prepared transactions, user triggers on serving tables, untrusted administrator DDL, and arbitrary stream definitions. Unknown or unsafe work must defer or fail before mutation. The manual lifecycle and shipping feature paths remain independent.

## Recovery and retention

Publication deletes the former generation’s witness in the same commit and keeps its OID registered. Retirement waits for PostgreSQL autovacuum to truncate the witness to zero, proving retained snapshots no longer need the deleted tuple. A crash can reset vacuum statistics before a retired witness is truncated. If a retired witness still occupies storage and has zero reported dead tuples, the worker records a dead tuple to schedule another autovacuum. It takes a nonblocking witness lock and checks the size again. A durable timestamp limits the nudge to once per witness per ten seconds. Retirement still waits for zero bytes. It verifies the journal, receipt, catalog OID and attached partition after taking nonblocking locks, then detaches and drops transactionally. A conflicting lock can defer the managed worker, including a differential refresh. Other scheduler jobs can proceed. The publisher and worker use the ordinary stream refresh lock and Shadow owner lease. Startup and periodic native reaping handle abandoned builds. The FULL finalizer also checks the native RUNNING job, PID and slot generation while holding its job row lock. Receipt reconciliation repairs terminal retry and cancellation outcomes after a committed FULL. A stale RUNNING receipt is recoverable when PostgreSQL has no matching backend start time. Native reaping still governs interrupted jobs without receipts, including its PID-liveness and retry limits. An independently committed allocation can be dropped by its registered identity. Unknown physical files after a crash during allocation cannot be deleted with SQL by relation identity. This case requires fail-closed quarantine, never raw file removal.

## Reproduce

Build from the draft branch in an isolated Docker environment with the same
dependencies as the graph experiment. The harness uses Testcontainers, the
existing trigger-capture fixture and a per-run disposable database. It sends
SIGKILL only to the container it started.

```sh
bash benchmarks/generation-lifecycle/direct/build.sh scheduled
cd benchmarks/generation-lifecycle
PYTHONPATH=. python3 -u direct/scheduled.py small
```

The image archives the pinned installed-extension research base documented in
`build.sh`, then injects the overlays into that temporary build context. Local
Apple Silicon reproduction used `GENERATION_BUILDER_IMAGE=pg_trickle_builder:pg18-generation-amd64`.
The 20-row fixture uses four native refresh-worker slots and a one-second
schedule. The driver submits durable administrator FULL requests and commits
source changes. Native workers pick the requests up on an eligible tick and
execute the ordinary differential path on other ticks. This scope leaves
production policy, migrations and automatic conversion out of the experiment.

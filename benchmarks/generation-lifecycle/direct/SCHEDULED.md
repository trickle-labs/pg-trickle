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

Publication deletes the former generation’s witness in the same commit and
keeps its OID registered. Retirement waits for PostgreSQL autovacuum to
truncate the witness to zero, proving retained snapshots no longer need the
deleted tuple. A crash can reset vacuum statistics before truncation. If a
retired witness still occupies storage and reports zero dead tuples, the
worker takes a nonblocking witness lock and checks its size again. It records
a dead tuple to schedule another autovacuum. A durable timestamp limits the
nudge to once per witness per ten seconds.

Retirement verifies the journal, receipt, catalog OID and attached partition
after taking nonblocking locks, then detaches and drops transactionally. A
conflicting lock can defer the managed worker, including a differential
refresh. Other scheduler jobs can proceed. The two-generation cap excludes
the fixed empty bootstrap sentinel.

The publisher and worker use the ordinary stream refresh lock and Shadow
owner lease. Startup and periodic native reaping handle abandoned builds.
The FULL finalizer also checks the native RUNNING job, PID and slot generation
while holding its job row lock. Receipt reconciliation repairs terminal retry
and cancellation outcomes after a committed FULL. A stale RUNNING receipt is
recoverable when PostgreSQL has no matching backend start time. Native
reaping still governs interrupted jobs without receipts, including its
PID-liveness and retry limits.

An independently committed allocation can be dropped by its registered
identity. If a crash during allocation leaves physical files with no catalog
identity, admission fails closed. The experiment never removes raw files.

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


## Negative results preserved

The first native scheduler image reached concurrent builds, backpressure and
both restart checkpoints. Its last assertion counted the initialization FULL
as a Shadow FULL. The corrected oracle counts only completed FULL history with
`merge_strategy_used = 'SHADOW_FULL'`.

A later image recovered the receipt for the committed job, with the exact
same generation and job ID after restart. The probe still observed an
8,192-byte retired witness with no pinned reader and [timed out waiting for
automatic retirement](scheduled-retirement-first.log). This motivated a bounded autovacuum nudge. No SQL
cleanup of the witness was performed by the probe.

## Installed evidence

The installed candidate is the scheduled overlay at
`7e0eb42d7bce7ed11c8457ff7cbd0b4975cef00a`. The archived extension source
is `8d2e4a63f77b57159c742eb900e92b1d9a22105b`. The test ran against
PostgreSQL 18.7 on Linux amd64.

| Artifact | SHA-256 |
| --- | --- |
| Scheduled Docker image | `4c9a5666a7c0118e932fe48f0bee43f73f75862b189b54d3f5c7f3805d1ab0de` |
| Installed scheduled `pg_trickle.so` | `69685c8af26c079746ea55bd1c61eff1868585b44cb688302f8508079950f2e8` |
| Stock containment image from `9c21f8d3` | `5afabe874c68d592e2f57cef7fd2562f6b7eb0d201e6bbdd125c8fce673ac06f` |
| Installed stock `pg_trickle.so` | `f5386eba7eef174f8ab71cad792eb04eb5170b993b9db5129c13167cb30ae5b0` |

The [small workload](scheduled-small.jsonl) verified two native workers in
flight at once and an unrelated physical stream progressing while both were
held at the build barrier. Each parent completed three requested FULLs and
two ordinary DIFFERENTIALs. The binary multiset oracle covered both parents,
the two-parent join, aggregate, DISTINCT and UNION ALL. The paused UNION ALL
consumer retained its outputs and frontier while the other consumers advanced,
then caught up after resume. A retained REPEATABLE READ prepared query kept
its old result, while a prepared statement in a concurrent session observed
both committed generations. Source writes completed while the builds were
held at the barrier.

The retained snapshot prevented a third allocation. After the reader
released it, both crash cases were exercised in the same database. One
interrupted build was reaped and its request retried. A committed receipt
survived an unacknowledged job and repaired its status without replaying
FULL. The first passing run returned to one retained serving leaf per
parent, with 13,631,488 bytes of owned relation files, zero unmapped
files and 33,554,432 bytes in the WAL directory. These are storage
inventory readings. A repeat in a fresh database had the same pass and retention counts,
zero unmapped files and 13,598,720 bytes of owned relation files. The logs verify
retirement after restart. They do not attribute retirement to a particular vacuum
cycle. Throughput and latency qualification remain outside this experiment.

Runtime guards refused managed restore, snapshot export, manual Shadow and
ordinary refresh, reinitialization, alter and drop. The reporting role could
read through the prepared statement and could not modify the view, selector or
pointer. In a separate instance started with `pg_trickle.parallel_refresh_mode=off`,
the ordinary stream advanced while the managed request, engine data and
frontier stayed unchanged. The stock image rejected `start_shadow_full_refresh`
for an ordinary `ga.engine`, accepted the locked `refresh_stream_table`, and
produced no Shadow build rows. [Guard logs](scheduled-guards.jsonl)

Local preflight passed `just fmt`, `just lint`,
`python3 -m unittest discover -s scripts -p 'test_*.py'` (410, one skip),
Ruff on the changed Python, rustfmt on the Rust fragment, `bash -n` and
`git diff --check`. The PR changes only benchmark code, docs and evidence.
The focused installed runs cover the overlay compiled in the disposable
image.

Independent review checked native policy reuse, running-job identity,
receipt repair, snapshot protection and the exact journal/receipt/partition
checks at retirement. Two limits remain. A conflicting reader lock or a
throttled vacuum nudge can defer the managed worker, including DIFFERENTIAL.
Native orphan cleanup for jobs with no receipt still depends on PostgreSQL
backend liveness and the native retry limit.

**Go for bounded experimental use. No-go for shipping.** The fixed contract
covers scheduled correctness on two small parents and their graph. Crashes
inside the allocation transaction can still require quarantine. Sustained
reader pressure, long-running storage bounds, and performance at larger
scales remain unqualified.

## Reproduce both containment probes

From `benchmarks/generation-lifecycle`, run the same assertions against the
scheduled image and the stock image described in the [parent README](../README.md).

```sh
PYTHONPATH=. python3 -c 'import sys; sys.path.insert(0,"direct"); import scheduled as s
s.e.IMAGE="pg_trickle_e2e:generation-scheduled"
with s.e.box_for_run().with_command("postgres -c pg_trickle.change_buffer_durability=logged -c pg_trickle.parallel_refresh_mode=off -c pg_trickle.min_schedule_seconds=1 -c pg_trickle.scheduler_interval_ms=100") as box, s.e.connect(box) as c:
    s.enable(c,False)
    s.setup(c)
    s.set_paused(c,False,"ga.engine","gb.engine")
    before=s.g.state(c,"ga","engine")
    s.enable(c,True)
    c.execute("UPDATE ordinary_src SET amount=21 WHERE id=1")
    s.e.wait(lambda: s.e.one(c,"SELECT amount FROM ordinary WHERE id=1")==21)
    s.e.wait(lambda: b"scheduled generation storage requires parallel dispatch" in box.get_wrapped_container().logs(tail=100))
    assert s.g.state(c,"ga","engine")==before
    assert s.receipt(c,"ga",1)==(None,None,None) and s.marker(c,"ga")==0
    assert s.e.one(c,"SELECT count(*) FROM ga.engine")==0
    s.e.log(passed=True,sequential_managed_rejected=True,unrelated_progress=True)' small

PYTHONPATH=. python3 -c 'import experiment as e; import psycopg
with e.box_for_run() as box, e.connect(box) as c:
    c.execute("CREATE SCHEMA ga; CREATE TABLE ga.base(id int PRIMARY KEY); INSERT INTO ga.base VALUES (1)")
    c.execute("SELECT pgtrickle.create_stream_table(%s,%s,%s,%s)", ("ga.engine","SELECT id FROM ga.base","1h","FULL"))
    assert e.one(c,"SHOW pg_trickle.full_refresh_strategy")=="locked"
    try:
        c.execute("SELECT pgtrickle.start_shadow_full_refresh(%s)",("ga.engine",))
    except psycopg.Error as exc:
        assert "shadow FULL execution is disabled" in str(exc), str(exc)
    else:
        raise AssertionError("shipping Shadow FULL became available")
    c.execute("INSERT INTO ga.base VALUES (2)")
    c.execute("SELECT pgtrickle.refresh_stream_table(%s)",("ga.engine",))
    assert c.execute("SELECT id FROM ga.engine ORDER BY id").fetchall()==[(1,),(2,)]
    assert e.one(c,"SELECT count(*) FROM pgtrickle.pgt_shadow_builds")==0
    e.log(passed=True, shipping_locked_full=True, shipping_shadow_rejected=True)' small
```

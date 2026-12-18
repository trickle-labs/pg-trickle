# Installed generation publication experiment

This is a disposable SQL adapter for one keyed two-source UNION ALL. It tests whether a separate serving relation can commit atomically with a real pg-trickle refresh. The extension still owns a physical stream table. The experiment adds a second indexed copy and gives readers a different name. It cannot protect clients that keep reading the physical stream table.

## Reproduction

Start at the repository root with Docker, the local pg_trickle_builder:pg18 image used by tests/Dockerfile.e2e, Python 3.12 and an empty virtual environment. Use a local disposable Docker host. The harness binds PostgreSQL to loopback and kills and restarts its own containers. Allow several GiB of free space beyond image storage for WAL, database files and temporary comparisons. No host database is used.

```sh
docker build --platform linux/amd64 -t pg_trickle_e2e:generation-9c21f8d3 -f tests/Dockerfile.e2e .
docker image inspect pg_trickle_e2e:generation-9c21f8d3 --format '{{.Id}} {{.Os}}/{{.Architecture}}'
docker run --rm --entrypoint sha256sum pg_trickle_e2e:generation-9c21f8d3 /usr/lib/postgresql/18/lib/pg_trickle.so
cd benchmarks/generation-lifecycle
python -m pip install -r requirements.txt
python -u experiment.py small > small.jsonl &&
python -u experiment.py wide > wide.jsonl
```

On Docker Desktop set DOCKER_HOST to the local socket if needed. Run with assertions enabled. An assertion failure or missing final passed record invalidates the run. A pass includes expected refusals and can include a quarantined fault cluster. Check the storage records separately. Testcontainers cleanup uses context managers with Ryuk disabled. Inspect leftovers after interrupting Python.

## What executes

* Main at 9c21f8d31d62b702786651b8c51870bddecabb59 includes #1721 containment (f26826e2). Nothing changes the guards in src/config/scheduler.rs, src/refresh or scheduler dispatch. The test asserts the locked default and never invokes Shadow FULL. No migration, extension SQL, GUC definition, production hook or conversion. This work is separate from draft #1711. Only the fixture shape comes from its 59ef6e26 stable-OID experiment.
* The installed extension creates an AUTO parent (engine) and two DIFFERENTIAL children (gold_a and gold_b) projecting key and first payload from engine. Both base tables use trigger capture. Buffers are logged. The scheduler is paused for deterministic ordering. All three tables use the real manual refresh API. Only A runs immediately after FULL. B retains its own data and frontier through A's refresh and a retirement crash, and catches up after the first subsequent parent differential.
* Clients get SELECT on security-barrier live and dependent report. Stable view OIDs hide a LIST partition set filtered by an MVCC singleton. Five local indexes cover row probe, key, company/date, account/type and ingestion time. Building empty indexes moves maintenance cost into the copy. No index plan guarantee. Physical-table privileges, table dependencies, foreign keys, writes, direct relation CDC and arbitrary client indexes cannot transparently transfer to this view.
* In one transaction the adapter sets force_full_refresh locally and calls pgtrickle.refresh_stream_table. The installed manual path owns safe bounds, source locks, locked FULL fallback, signed old/new capture, history and frontier advancement (src/api/refresh_ops.rs and src/refresh/merge/mod.rs). The test requires a new completed FULL fallback history row, changed frontier and both source ShareLocks. Under those locks it copies engine including native row identities, attaches the checked leaf, changes root, deletes the previous witness and releases the reservation. One commit makes the new pointer, data, history, frontier and signed CDC durable together. A concurrent source insert must actually block on the publisher, then appear in the source buffer beyond the published LSN. It is excluded only from the FULL oracle and required thereafter.
* A generic prepared lookup and aggregate scan run as reporter across publication with a two-second statement timeout. They must progress from old to new without reversal, with the expected count and key sum on scans. Two retained REPEATABLE READ snapshots must still read old data, including first access after commit. Continuous probes sample invariants. Separate bidirectional EXCEPT ALL comparisons of record_send images check complete source, serving, engine, engine identities and both child projections at their respective boundaries.
* Five subsequent cycles change both sources and request differential execution. Each parent and child call must record a new completed DIFFERENTIAL without fallback. A temporary set of pre-call change IDs isolates the new engine images for the serving copy under the single-publisher assumption. The adapter verifies exact signed images including identities against the full before/after multiset and applies deletes and inserts to the current leaf in the same transaction. No extension change buffer or frontier is written by the adapter. Each refreshed child must reach the actual batch's maximum LSN. The FULL oracle excludes the extension's S sentinel, which stays in the real buffer. Neither child reads a simulated event stream.

## Recovery boundaries

Two slots include in-flight reservations. A serialized admission check charges 16 MiB small or 768 MiB wide against a database budget four times that size, before creating storage. Tests force byte refusal and third-slot refusal. Publication checks observed database growth again before switching. These are fixture limits. WAL, temporary space, transient peaks, future differential growth and competing publishers need separate controls. This is no hard disk quota.

A logged per-generation witness is deleted with the pointer switch. A retained snapshot prevents VACUUM from truncating it to zero. Only after that check does the adapter detach concurrently. Disposal rechecks root, registered relation OIDs, charge and detached status under locks, uses NOWAIT on the owned leaf and marker and drops with RESTRICT. Failed builds have their own charged, detached state. The test owns the entire database and assumes no other DDL.

Each fault runs once with backend cancellation and once with container SIGKILL and restart on the same storage.

1. A loaded disposable slot uses CREATE INDEX CONCURRENTLY with a gated expression. The harness observes the building phase and advisory wait, verifies the invalid index and discards the owned slot. This exercises actual index construction under load. The successful path uses ordinary empty index creation.
2. An interrupt after the pointer change before commit must restore the original generation, witness, engine contents, histories, frontiers and buffer count. The final revision also compares the complete saved source A and parent output buffers after rollback. A nonzero unmapped main file blocks admission. No raw files are removed. The detector only covers numeric main files in this database's default tablespace. It cannot certify all forks, segments or filesystem recovery.
3. In a fresh container the successful publication is followed by interruption after detached DROP before commit. Both slots and paused state must survive. The retry retires the old slot before five differential cycles. No crash mid-detach, arbitrary process resumption, scheduler race, replication or standby snapshot claim.

## Evidence and scope

The measured executable is 35ebae8f485db9f8392aba0c5aa26644ff8bbb0b. PostgreSQL 18.7 on linux/amd64 preloaded pg_trickle 0.109.0. Docker Desktop reused cached layers. The Dockerfile and all extension build inputs under src, verification, tests, Cargo.toml, Cargo.lock and pg_trickle.control match the main revision above. No release package was substituted.

| Local artifact | SHA-256 |
|---|---|
| Builder image | bcd955f0be91920f9080d1efc4399dc5376341fd1db0fa175a96544545d5fd92 |
| Inspected E2E image | 5afabe874c68d592e2f57cef7fd2562f6b7eb0d201e6bbdd125c8fce673ac06f |
| Installed pg_trickle.so | f5386eba7eef174f8ab71cad792eb04eb5170b993b9db5129c13167cb30ae5b0 |

The first small attempt incorrectly required an empty parent buffer. Inspection found a sentinel at LSN 0/0. After excluding S only from the data oracle, the small run passed. Independent static review of source and that run led to verifying the exact blocked insert above the frontier, rejecting unexpected unmapped storage in clean phases and separating signed validation time. The [initial revised small run](evidence/small-initial.jsonl) passed before starting wide at 8073a4157d3612c77cdee86254b8de45bbe8906c. The [first wide attempt](evidence/wide-interrupted.log) at that revision completed two cycles. Docker events recorded an unexpected kill and removal during cycle three's parent comparison, followed by a cleanup conflict (409). The initiator is unknown. There was no pass. The final revision adds unique container names in the logs and saved-buffer comparisons on rollback. Small passed again before wide was restarted from scratch.

Initial local preflight under Python 3.9 failed on a union annotation in gen_test_schema.py. The sandbox script run also encountered denied /dev/fd access (279 tests, 10 failures, 20 errors, one skip). With /opt/homebrew/bin first on PATH, just fmt followed by just lint passed. Host `python3 -m unittest discover -s scripts -p 'test_*.py'` ran 410 tests with one skip and no failures. In this directory `ruff format --check *.py` and `ruff check *.py` passed. The benchmark-only paths are excluded from runtime classification in .github/ci-paths.yml. No Rust, shipped SQL or existing test harness changed. No general Rust suite, full hosted suite or 25M qualification was run.

Times are client milliseconds. Complete sums reservation, empty indexes and the FULL transaction through commit including fence observation. It excludes opening reader connections, post-commit oracles and child refreshes. Pointer includes witness and charge updates, with commit separate. Reader overlap counts entire queries intersecting the transaction. These are latency samples, not lock traces or retirement coverage. Differential transaction time includes the separately measured full-image oracle. WAL is cluster insert-LSN movement including concurrent work. Database size and WAL directory are point samples. Relation totals include indexes and TOAST.

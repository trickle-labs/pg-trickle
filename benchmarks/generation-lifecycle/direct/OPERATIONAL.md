# Native scheduled wide qualification

**No-go for progressive scale.** This extends the [earlier decision](https://github.com/trickle-labs/pg-trickle/pull/1739#issuecomment-7832960368). Keep the experiment in draft. All changes live in the benchmark. No dispatch, migration or shipping changes. The installed test checks the locked default. See [containment and stock negative controls](SCHEDULED.md).

## Reproduction and bounds

Start at draft e7793966464b1b631dba4acc28ddac3423461fb9. As in the small experiment, the builder archives 8d2e4a63f77b57159c742eb900e92b1d9a22105b, applies the scheduled overlay, then applies the wide-only patch to that temporary context. The patch changes fixture reservations, index definitions, diagnostic logging and a pre-registration barrier. Small scheduled builds keep their original contract.

The [build log](operational/pg-trickle-1739-reader-build.log) identifies the installed Linux amd64 PostgreSQL 18.7 image `sha256:622693a1e433852d0aa1d7a8c15eeddee3ef09a5217dbae4a958118e527d97f5`. The patched Rust file compared byte-for-byte equal to the retained build context. Docker image inspection confirmed that digest and the installed pg_trickle.so SHA-256 was `85f9f127b5491de5ef27ffc6d49f18912a58b020e40fecb167d2a59ed45d58dc`.

Use the pinned Python requirements one directory up. Run each command from direct with fresh stdout and stderr logs. The last command deliberately retains a unique Docker volume. Never reuse it for another run.

```sh
GENERATION_BUILDER_IMAGE=pg_trickle_builder:pg18-generation-amd64 bash build.sh wide
PYTHONPATH=.. python -u scheduled_wide.py
PYTHONPATH=.. python -u scheduled_wide.py insert
PYTHONPATH=.. python -u scheduled_wide.py focused
PYTHONPATH=.. python -u diagnose_allocation_retained.py
```

The [initial preflight](WIDE_PREFLIGHT.md) and [original budget](https://github.com/trickle-labs/pg-trickle/pull/1739#issuecomment-7832221516) remain historical evidence. Before these runs the host reported 176 GiB available and 32 GiB RAM. Docker reported 10 CPUs, 16,787,615,744 memory bytes and 791,822,044 KiB free. Two unrelated containers were running. Each test instance had four CPUs, 3 GiB memory, two native refresh slots and a one-second schedule. Up to two test instances overlapped. These are shared-host observations. The lifecycle uses a 1 GiB per-process temp limit, a 20-minute alarm, 240-second barrier waits and three-second reader statements. The retained allocation probe used a 900-second alarm. Slot admission requires fewer than two charged generations and database bytes plus existing charges plus 768 MiB below 3 GiB. These are admission checks, not filesystem quotas.

## Recovery procedure for this fixture

1. Stop admission, keep the database and volume isolated, and preserve the installed image, server log, job rows, receipts, pointer, slots, frontiers and file inventory. The crash probes persist disabled scheduling before killing only their own postmaster. Inspect the same database after restart before enabling the scheduler.
2. For a committed receipt verify the build ID, generation, job ID, history and root. Reconcile the job through native receipt handling. Do not resubmit FULL. For a registered but interrupted build let the native reaper verify schema, name, OID and the shadow build/generation/OID tag before a supported drop. Require the original target and witness absent, the reservation released, no unexpected physical bytes, and only one completed publication per request. A retained published leaf also needs its witness vacuumed, receipt verified and partition membership checked under lock.
3. For an interrupted allocation without a committed identity, compare the database default-tablespace inventory with pg_class including forks and segments. Record zero-length names too. A numerical filename, apparent size, or correspondence with an uncommitted object cannot authorize deletion. Keep admission disabled on any unresolved ownership or accounting discrepancy. Do not unlink files, rewrite catalogs, clear slots by hand or discard the volume. Escalate to a separately reviewed PostgreSQL-supported recovery or restore into an isolated clean database, with fresh physical reconciliation and exact frontier checks before any readmission. No in-place cure was demonstrated.

The first anonymous-volume probe lost physical quarantine on teardown. Its [inventory](operational/pg-trickle-1739-allocation-diagnostic-first.log) survives. The [first retained probe](operational/pg-trickle-1739-allocation-retained-first.log) used pgtrickle-1739-quarantine-20261218. The [additional retained probe](operational/alloc1739redo.log) used pgtrickle-1739-quarantine-0a1685d717c64d09901bfa138dd4340d. A read-only mount confirmed the retained base/5/1778171 file and 1,270,660 KiB allocated for the volume. Both volumes must remain quarantined.

The [before/after manifest](operational/pg-trickle-1739-allocation-retained-redo.jsonl) shows six unmapped 8,192-byte files and two zero-length names. The catalog owned 445,390,848 bytes after restart. Adding 49,152 unresolved bytes gives 445,440,000 numeric relation bytes. The remaining 161,471 of 445,601,471 database bytes fall outside this filename filter. The WAL directory accounted for another 838,860,800 bytes. These are distinct scopes. The database total already includes the unresolved bytes. Root, source frontier and empty receipt survived. Jobs 34 and 36 refused admission, leaving zero builds and unchanged slots and unmapped nonzero files. The combined capacity/file error cannot distinguish its predicates alone. There were no charged slots and ample admission headroom. The unknown files independently fail the file check.

## Workload and evidence

The installed overlay used one managed two-branch UNION ALL parent over two 10,000-row trigger sources. The 61-column result keeps the row-probe expression, satz_id, fa_nr_src/erst_ae_dat, kto_nr/satz_art and ingested_at indexes. Native one-second singleton jobs handle queued administrator FULL requests and ordinary DIFFERENTIAL work. After the first generation the test adds a downstream silver projection and gold SUM/COUNT grouped by fa_nr_src, both reading the parent, plus an independently scheduled ordinary physical copy. This is the wide fixture's graph, not the full monthly production query.

[Mixed stdout](operational/1739op3.log) and [server](operational/server-1797577370399824000.log) cover the full sequence. [Insert stdout](operational/1739insert.log) and [server](operational/server-1797577378422650000.log) exercise sustained ingestion. Raw stdout is a stream of JSON objects. Two reader records share a line. Samples list database bytes, WAL directory bytes, temp bytes, running worker PIDs, latest build state, total change-table bytes including indexes, and active autovacuum workers. Build arrays follow the column order in scheduled_wide.py. The two-worker configuration produced overlapping native jobs in 21 of 171 mixed samples and 7 of 72 insert samples. The driver never manually executes a refresh.

Mixed writers each committed three 1,000-change transactions, five seconds apart, during bulk construction. Each batch updates 998 keys, deletes one and inserts one. Gate 103 held bulk completion until both writers finished. Its 686 ms advisory delay is included. The insert writers ran from request through receipt at 15-second intervals with a ten-batch cap each. Six 1,000-row transactions committed. Gate 108 held acknowledgement after commit. Concurrent READ COMMITTED clients issued point/range queries. An unrelated update was due every ten seconds.

| Observed metric | Mixed | Insert |
|---|---:|---:|
| Bootstrap FULL ms | 18,718.768 | 18,857.525 |
| Replacement request through receipt and checks ms | 88,267.801 | 37,171.312 |
| Snapshot queue / hold ms | 11 / 7 | 12 / 8 |
| Bulk / indexing ms | 12,881 / 8,606 | 12,714 / 9,501 |
| Catch-up rows / ms, one round | 11,988 / 52,751 | 2,000 / 2,375 |
| Applied rows/s | 227.3 | 842.1 |
| Diff staging ms | 9,777 | 9,939 |
| Cutover queue / recorded hold / commit ms | unavailable / 9 / 17 | unavailable / 10 / 6 |
| Replacement interval WAL generated, bytes | 1,103,440,944 | 749,849,872 |
| Sampled database high-water, bytes | 1,359,754,943 | 1,146,361,535 |
| Sampled WAL directory peak, bytes | 1,073,741,824 | 1,073,741,824 |
| Sampled temp peak, bytes | 214,491,160 | 174,374,604 |
| Sampled change-table peak, bytes | 599,203,840 | 356,704,256 |
| Writer transaction median / max ms | 900.720 / 1,145.699 | 827.586 / 847.685 |
| Unrelated completions / worst observed latency ms | 9 / 1,585.994 | 4 / 1,460.913 |

WAL deltas are cluster-wide within each disposable instance. Setup through cycle five generated 3,304,279,568 bytes in mixed. Setup through the insert drain generated 2,426,620,232 bytes. Phase fields are native measurements. The test finalizer's hold timer starts at attachment and ends before history and acknowledgement. Commit timing can arrive after the receipt. [Later mixed storage observations](operational/1739storage-mixed.log) began during witness retention and ended at the intentional crash. The separate storage.sh sampler saw up to 2,443,492 KiB allocated under PGDATA, 492,756,992 table bytes and 8,077,312 index bytes for registered slots and 271,548,416 temp bytes. These maxima need not coincide. Do not sum overlapping scopes. The sampler takes a driver container name and stops on container exit. Sampling has gaps and cannot certify a complete physical peak.

| Reader | Queries | p50 / p99 / max end-to-end ms |
|---|---:|---:|
| Mixed parent | 2,375 | 1.306 / 10.242 / 43.046 |
| Mixed silver | 2,141 | 5.147 / 17.056 / 58.059 |
| Mixed gold | 2,383 | 1.231 / 8.594 / 33.093 |
| Insert parent | 1,005 | 1.182 / 9.697 / 58.546 |
| Insert silver | 899 | 5.309 / 20.996 / 43.355 |
| Insert gold | 1,015 | 1.051 / 10.480 / 22.948 |

### #1561 availability verdict

Zero reader errors across 9,818 measured calls. Keep the reader AccessExclusive wait limit below 50 ms. The two slower end-to-end maxima do not by themselves prove lock waits. Keep source ShareLock waits below 100 ms during snapshot and zero thereafter. The insert ROW EXCLUSIVE acquisition round trips had median 1.598 ms and p99/max 6.312 ms. No corresponding application wait appeared in the 1 ms server logs or roughly 20 ms lock samples. The recorded mixed advisory wait was worker 228 waiting for the driver. Neither writer-to-writer extension contention nor exact worker/helper blocking was observed for the application clients. Sub-sample waits, phase gaps, and uncertain attribution remain **inconclusive**. No zero-wait or cumulative disruption claim. A comparable locked run, complete pin and physical 2.5× headroom proof, continuous mixed traffic across all phases and actual phase-by-phase EXPLAIN (ANALYZE, BUFFERS) evidence remain outstanding. No production-size run.

### Exactness and reader deferral

The binary oracle uses record_send and EXCEPT ALL in both directions. It independently constructs SET_KEY(branch, SCAN_KEY(satz_id)) for every parent row. The mixed run drains and stops both writers before catch-up, checks both source LSN lower bounds and compares the parent and each downstream user result to the source query in one repeatable snapshot. No intervening parent differential occurred before verification. Paused gold retained its previous output and frontier. After resume both consumers reached 0/91C95E60 within 8.776 seconds of resume. In the insert run the parent cut 0/7A8F94F7 included 24,000 rows. The insert-only oracle excludes keys with later CDC entries while the published job is held. After drain the full graph matched 26,000 rows and both consumers reported 0/8EB74220.

A prepublication snapshot keeps the old witness alive. A different postpublication reader can retain relation locks even once vacuum truncates that witness. Worker take_job executes maintain before choosing between FULL and DIFFERENTIAL. The exclusive witness lock succeeds, then LOCK TABLE ONLY ga.generations IN ACCESS EXCLUSIVE MODE NOWAIT conflicts with reader 1357's ACCESS SHARE. Jobs 456, 458 and 461 returned 55P03 before reaching differential dispatch. The worker aborts retirement and defers the job. This couples freshness to optional retirement and backoff. The [earlier independent observation](operational/pg-trickle-1739-reader-diagnostic.jsonl) took 11.897 s after release. Its [server log](operational/pg-trickle-1739-reader-diagnostic-server.log) records the same failed parent lock.

| Cycle | Parent ms from source commit observation | Silver ms | Gold ms | Signed cut |
|---|---:|---:|---:|---|
| 1 | 7,874.904 | 8,234.463 | 8,236.574 | 0/C1DC00D0 |
| 2 | 968.019 | 1,309.200 | 1,323.137 | 0/C3095158 |
| 3 | 857.739 | 1,186.166 | 1,204.770 | 0/C425D710 |
| 4 | 1,084.405 | 1,435.184 | 1,436.815 | 0/C5DF05E8 |
| 5 | 952.637 | 1,291.673 | 1,292.961 | 0/C6B09240 |

Cycle one held the conflicting reader for 5,459.273 ms and resumed 2,412.191 ms after release. Each cycle had two signed deletes and two inserts, one completed non-fallback differential per stream, equal consumer cuts, exact multisets and unchanged FULL receipt (2,44,2). No starvation or duplicate publication was observed in this bounded sequence. Sequential polling gives observation upper bounds. Continuous overlapping readers could still starve retirement.

### Registered recovery

FULL 3 published while generation 2 was retained. Job 664 deferred request 4 at two slots. Releasing the snapshot permitted native retirement. A crash during bulk build 5 left a committed reservation for leaf 8382725 and witness 8382742. Recovery retained the previous frontier and empty request receipt, marked 5 aborted and removed both OIDs and its slot. Build 37 published request 4 as generation 5. A second crash after commit but before acknowledgement preserved receipt (37,707,5). Native reconciliation set the original job to SUCCEEDED. Four FULLs remained, with one serving leaf plus the bootstrap sentinel and an empty engine. After checkpoints the scoped inventory had 967,204,864 owned bytes and zero unmapped files. The graph again matched, with both consumers at 1/D1DA28. This successful registered cleanup does not authorize disposal of unregistered files.

## Evidence boundaries and first attempts

The [original scheduled smoke](operational/pg-trickle-1739-wide-smoke-first.log) reached build 9 only after eight observed snapshot timeouts. The [separate helper trace](operational/pg-trickle-1739-snapshot-diagnostic.jsonl) shows autovacuum activity during a timeout. It does not establish the lock tag or explain all eight failures. Mixed [attempt one](operational/1739op1.log) and [attempt two](operational/1739op2.log) completed their replacement FULLs in 93.842 and 93.379 seconds, then both failed reading a PID after the reporting connection closed. The first waited 221.551 seconds for post-bootstrap autovacuum quiet. The second overlapped the first and used explicit fixture VACUUM (ANALYZE) before bootstrap. The corrected runs use that setup and capture reader PIDs before closing. The server logs include setup vacuum cancellations and the pre-existing postmaster-only setting reload diagnostic. No attempt counts as a clean first pass. Logs retain failed attempts with trailing whitespace and line endings normalized where necessary. The auxiliary first SQL sampler stopped with its container.

The driver commit is 3013182807edf9c9f5da951d4dd1bfdec61d2a58. These installed runs used working copies during development. The committed driver consolidates the focused invocation, checks the observed signed counts explicitly and requires an observed quarantine for the allocation probe. Its allocation runner now shares the lifecycle container options and alarm. The retained crash evidence used the earlier 900-second driver without the lifecycle temp or lock logging settings. No independent execution or byte-identical rerun of the consolidated driver is claimed.

Independent static review checked the lock trace, ownership rules, mixed cycles, insert cut, latency and both registered restarts. The decision remains no-go until snapshot handoff failures, admission under uncertain physical ownership, starvation under sustained readers and the outstanding availability evidence are resolved.

### Focused repeat and validation

The [focused repeat](operational/1739focus.log) used one update per branch at replacement, independent of the continuous traffic arms. Four deferred jobs accompanied 7,775.017 ms of reader retention after mutation. The first differential completed 9,800.562 ms after release and 17,579.455 ms after the change. All five cycles again had two deletes and two inserts, matching frontiers and exact multisets. Both restart probes completed with receipt (37,746,5) and zero final unmapped files. The [storage sampler](operational/1739storage-focus.log) peaked at 2,153,320 KiB under PGDATA before losing its connection at the intentional restart. See the [server trace](operational/server-1797577597457418000.log).

Local checks on the consolidated benchmark source passed with `just fmt`, `just lint`, `bash -n build.sh`, `bash -n storage.sh`, `ruff format --check *.py` and `ruff check scheduled_wide.py wide_*.py diagnose_allocation_retained.py`. Directory-wide Ruff checking separately flagged import sorting in unchanged graph.py, lifecycle.py and scheduled.py. The sandboxed `python3 -m unittest discover -s scripts -p 'test_*.py'` had five failures, one error and a skip including denied process inspection and /dev/fd access. Host execution ran 410 with one skipped and no failures. CI path classification excludes this benchmark-only diff from runtime and harness tiers. No production qualification is inferred.

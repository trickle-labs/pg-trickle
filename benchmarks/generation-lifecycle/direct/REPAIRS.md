# Scheduled generation repairs at 20K

**No-go for progressive scale.** Continue draft #1739 from 0f37393b08dd84185bff759e875e3f8727068cd4. This supersedes the [first wide decision](OPERATIONAL.md) for the affected paths. All changes are confined to this benchmark. No dispatch, shipping code, migration or default changes. The installed fixture asserts locked and two native refresh workers.

## What made the reader block progress

The selected generation is protected by a snapshot-visible root. An older snapshot can still see the deleted witness row and keeps vacuum from truncating its heap. Even after that snapshot ends and the witness reaches zero bytes, a second reader on the new root can hold AccessShareLock on ga.generations. The old scheduler path tried retirement before choosing the refresh action. LOCK TABLE ONLY ga.generations IN ACCESS EXCLUSIVE MODE NOWAIT failed with 55P03 and the worker deferred the whole job.

The wide overlay keeps the separate retirement transaction. On a lock conflict at one of its four explicit NOWAIT operations the worker aborts that transaction, preserves the slot and rechecks admission, binding and the current worker lease. Ordinary native DIFFERENTIAL can then use the selected generation. A pending FULL cannot take another slot on lock conflict or at the two-generation limit. The same ticket remains pending. Unknown errors, identity failures and active-refresh conflicts still fail closed. No exclusive lock was weakened. Retirement still runs opportunistically on scheduled jobs, with no independent timer or extra worker.

## Mixed catch-up diagnosis

[Shadow](repair/shadow-window.log) and [direct](repair/direct-window.log) ran sequentially on the same control image. Each used 2 × 10,000 source rows, 61 output columns, five valid target indexes and identical changes after bulk construction while gate 103 held the worker. Shadow used the original index clone path, direct used the fixture builder. Both run the same native Shadow catch-up function. Both stopped before diff staging at gate 111, with no finalizer or publication. Each candidate passed a binary multiset comparison including independent row identities at a committed frontier covering both source heads. This isolates catch-up, not the rest of Shadow FULL.

| One round, milliseconds | Shadow | Direct |
|---|---:|---:|
| Native total | 51,565 | 49,587 |
| Barrier / eligibility checks | 8.961 | 9.103 |
| CDC staging | 2,854.794 | 2,828.157 |
| Generate delta SQL and prepare target | 25.298 | 26.360 |
| Materialize delta | 43,669.364 | 42,390.235 |
| Apply including five indexes | 4,995.797 | 4,321.836 |
| Cleanup and validation inside window | 0.591 | 0.557 |
| Outside timed window including transaction overhead, approximate | 10 | 11 |
| Applied images per second | 232.5 | 241.8 |

The server logs record cumulative microseconds from the start of the window. Subtract adjacent counters. Native total includes the surrounding round and is recorded in integer milliseconds. The residual is an observation, not a fitted fixed cost. The 200-row probes include empty rounds as a check on fixed overhead. Auto-explain captured nested ANALYZE, BUFFERS and WAL plans at 10 ms. For PIDs 475 and 476 respectively, DELETE took 3,291 / 2,668 ms and INSERT 1,694 / 1,644 ms. They are included in apply. A separate logged 1,000-image insert into empty scratch heaps gave 239.701 and 239.920 ms without indexes versus 248.592 and 247.555 ms with five. Mean incremental cost was 8.26 ms and about 392 KB WAL. This small paired probe does not isolate index maintenance on a populated leaf.

The [prior 227.3](OPERATIONAL.md) is 11,988 applied images divided by 52.751 seconds. Six batches each changed 998 rows and deleted and inserted one row. That is 6,000 logical mutations (113.7/s), not 11,988 updates. Neither build time nor downstream drain is in this denominator. The older insert-only round (2,000 images in 2.375 seconds) had a different mix and size. It is not a matched speedup.

The dominant INSERT INTO pg_temp.__pgt_delta_1 plan estimated one joined row on each heavy branch. Both plans scanned each 5,994-row temporary CDC table 2,994 times joining __pgt_row_id to __pk_hash. That is 35,892,072 visits across two branches, before the other scans. The two nested loops took 18.143 and 17.191 seconds in Shadow and 17.129 and 16.951 seconds in direct. Each materialization wrote 46,678 temp blocks. The cost is shared mixed-window execution. The only speed change builds a temporary btree and analyzes that join key after staging. Its cost is charged to staging. The target maintains the same five indexes.

## Ownership and recovery

A durable intent can precede heap creation. It reserves the build ID, request, original root, anchor and 768 MiB in a separate transaction under the native admission lock. Only ga can allocate here. The singleton intent represents the one requested reservation, counted once in the admission formula. The same request may reuse its ID only with matching identity, a clean file inventory and no matching build. Under native serialization, claim rechecks capacity, pause state and current worker/job ownership and deletes the intent transactionally with physical creation and slot registration. The charge moves to the slot at commit. Neither the intent nor a filename proves ownership of an uncommitted relfilenode.

1. Isolate the database, persist scheduling off before restart and keep the original volume. Preserve receipts, root, frontiers, slots, intent, build state and the default tablespace file manifest. Account for forks, segments and zero-length names.
2. At gate 110, before physical allocation, require an unchanged intent and empty receipt, unchanged publication state and a clean inventory. Resume the same queued request through normal native admission only. On owner drift keep admission closed.
3. At gate 103, after registration, allow only the native reaper to verify the committed schema, relation name, OID and identity tag. Verify aborted builds have no surviving target, old charges are gone, one receipt is published, data are exact and the checkpointed inventory reconciles. For already committed tickets use the [receipt procedure](OPERATIONAL.md#recovery-procedure-for-this-fixture).
4. At gate 109, between physical creation and registration commit, preserve the charge and volume when files cannot be attributed. Refuse new allocations. Never unlink files, synthesize ownership or clear the intent manually. Keep the database isolated pending separately reviewed supported recovery or restore into a clean isolated database with full reconciliation. No safe in-place cleanup was established for this case.

The first [anchor drift attempt](repair/drift2.log.gz) on the intermediate image failed its diagnostic barrier. [Job evidence](repair/drift2.sql.txt.gz) shows a generic SPI cursor error, no published result or new slot and the charge intact. An empty RETURNING result triggered SPI before the ownership error could be reported. Both reservation and claim now wrap RETURNING in a scalar SELECT. The test checks the immediate claim failure and the next reservation refusal separately.

## Reproduction and evidence boundaries

From this directory use the pinned Python environment from the parent and a fresh log name per invocation. These commands kill only their own disposable postmaster in crash tests. The quarantine probe creates a unique permanent volume. Do not rerun in an existing volume.

```sh
GENERATION_BUILDER_IMAGE=pg_trickle_builder:pg18-generation-amd64 bash build.sh wide
export PYTHONPATH=..
python -u repair_checks.py drift
python -u repair_checks.py allocation
python -u diagnose_allocation_retained.py
python -u repair_checks.py retirement
python -u compare_window.py direct probe
python -u scheduled_wide.py
```

The build archives 8d2e4a63f77b57159c742eb900e92b1d9a22105b. To reconstruct either earlier Rust context, apply the corresponding compressed patch with patch -p0 in the disposable archive after the wide overlay and before docker build. The original paired comparison ran compare_window.py shadow and compare_window.py direct with the control image. Its writer lacked the later explicit NOWAIT pre-lock. The SQL mutations were identical. No larger insert campaign was run.

| Build | Docker image SHA-256 | Installed pg_trickle.so SHA-256 |
|---|---|---|
| [Control](repair/control.patch.gz) | 236e42e688421fb68888890ef87733a7c57bfd7d55d67c8c3bfe2561bd427c14 | f9144ea8368c949c9df4529c211aabbab6eabe8016cfeb4ba573afc39bde6064 |
| [Intermediate](repair/intermediate.patch.gz) | 2c254e832c68fae20f827f50d82c695c8302ed998ae844e996743c43f15004a1 | d5d053bf02d02c52bef20edf156a432f88ba16958102276c7ac482224ab3d459 |
| [Final](repair/1739-repair-build3.log.gz) | d5b187198927d1398102322de4509009ddfd9523abaa41ce2441c9b9420245e1 | 2c65002e12033698e72ae5c3ef96b414cfa19475195dfc413c7f5f5f8bd5f0bd |

All three regenerated src trees matched the corresponding retained Docker build contexts recursively. The server is PostgreSQL 18.7 linux/amd64. [Raw evidence](repair) groups stdout by run and server logs and disk samples by directory named in stdout. Server logs are gzip compressed without modifying their contents. The initial drift driver timed out waiting for the specific error, and its traceback read source lines edited during that wait. The SQL snapshot preserves the actual first failure.

### Bounds

The host reported 169 GiB available, Docker 10 CPUs, 16,787,615,744 bytes memory and initially 789,278,400 KiB available in the VM. Two unrelated containers were left running. Each disposable database has four CPUs, 3 GiB memory, logged CDC, 1 GiB per-process temp limit, two native workers, one-second schedules, 1,200 s alarm and 240 s per barrier. Readers use a 3 s statement timeout. Retained mixed writers cap each branch at 60 transactions spaced 0.5 s apart. FULL 3 uses 60 per branch at 2 s intervals. Admission remains fewer than two real slots and database size plus charges plus the requested 768 MiB below 3 GiB.

Disk samples list nanoseconds, host free bytes, VM free KiB, PGDATA allocated KiB, WAL allocated KiB, then for the intermediate and final images cgroup memory high-water bytes, then optional temp KiB. A restart can interrupt sampling. The sampler checks 7.5 GiB free and PGDATA below 7.5 GiB about once a second. SQL samples during the replacement builds record database, WAL directory and temp bytes, active worker PIDs, latest build state, change-table bytes, autovacuum count, source pins, slot and intent charges, and registered leaf bytes. Per-source triples give visible rows, rows after the observed pin and whole relation bytes. A missing pin gives zero in the second field, not proof of no retention. Those statements are not an atomic cluster snapshot. The database includes its temp files and unresolved bytes. PGDATA includes WAL. Do not sum overlapping scopes. Sampled peaks do not establish a filesystem quota or exact instantaneous maximum.

### Focused results

All five final-image 200-row checks passed. Each used the wide schema. The [prepublication probe](repair/direct-probe3.log) applied 400 images in 499 ms and matched exactly. Under [retention](repair/retire3.log) reader 109 held AccessShareLock, two writers each committed six mixed transactions, four differentials completed and ordinary advanced from 10 to 12. Both the retained and reclaimed checks matched. After release the third ticket published once and reclamation returned to one real generation within 2.349 s.

[Drift](repair/drift3.log) refused the invalid claim and the following attempt to reuse the intent. [Four SIGKILL restarts](repair/allocation3.log) preserved request 1, build ID 1 and charge 805,306,368 across two preallocation interruptions. Two registered interruptions resulted in builds 1 and 100 being aborted. Build 133 published once as generation 3. The checkpoint reported 21,069,824 owned numeric bytes and no unknown files.

Three separate gate-109 interruptions left the same six 8,192-byte unmapped files and two zero-length names in their respective databases. The retained volumes are named pgtrickle-1739-quarantine- followed by the ID below. Keep them isolated along with the older quarantines in OPERATIONAL.md.

| Manifest | Build | Refused jobs |
|---|---|---|
| [f1c949b1f9924fad901d08dca3c42585](repair/allocation-f1c949b1f9924fad901d08dca3c42585.jsonl) | Control | 34, 36 |
| [106a1763c2444365a551ef4eeb7178e1](repair/allocation-106a1763c2444365a551ef4eeb7178e1.jsonl) | Control | 35, 36 |
| [9ac7a4f3e4414621a6a5732e7941d70c](repair/allocation-9ac7a4f3e4414621a6a5732e7941d70c.jsonl) | Final | 34, 36 |

[Final restart](repair/quarantine3.log) accounted for 21,078,016 owned bytes plus 49,152 unknown bytes plus 161,471 outside the numeric relation filter, equal to 21,288,639 database bytes. WAL directory bytes were 33,554,432. The reservation remained and no new build or slot appeared despite free capacity. The combined admission error alone would not distinguish a space failure. The inventory and budget independently establish the file discrepancy.

## One operational attempt

[Driver](repair/operational3.log) and [server plans and lock waits](repair/operational-1797579912517265000/server.log.gz) cover the scheduled lifecycle. Parse stdout as successive JSON objects, since concurrent writes can share a line. Only the control probes used gates 103 and 111 together. The operational driver issued requests and source DML, with no manual refresh.

| FULL 2 | Measured |
|---|---:|
| Bootstrap FULL 1 | 17,772.811 ms |
| Replacement request through receipt and checks | 47,640.481 ms |
| Snapshot queue / hold | 12 / 7 ms |
| Bulk / indexes | 12,335 / 7,748 ms |
| Catch-up | 11,988 images in 14,592 ms (821.5/s) |
| Diff staging | 9,058 ms |
| Cutover queue / recorded hold / commit | unavailable / 9 / 15 ms |
| Cluster WAL generated in replacement interval | 1,104,764,808 bytes |
| Ordinary completions / worst time | 5 / 1,846.134 ms |
| Source transaction median / max | 741.601 / 799.280 ms |

Worker 1034 and helper 1036 ran the replacement. The measured interval includes 1,902.153 ms waiting for the driver PID 69 at advisory gate 103. The six transactions finished before that gate opened. Of 90 SQL samples, 10 showed two running jobs. The paused gold rows and frontier stayed unchanged and the old snapshot still read its old value. After resume silver and gold reached 0/91A64480 within 8,741.696 ms. The exact check included both source heads with no intervening parent differential.

The new window spent 9.452 ms in checks, 2,907.133 ms staging with the temporary indexes and statistics, 26.034 ms generating and preparing, 7,252.498 ms materializing, 4,386.236 ms applying and 0.527 ms in trailing checks. The drop from 42.390 s to 7.252 s in materialization accounts for the improvement. The operational run includes traffic and a populated prior generation. This is one observation, not a repeatability estimate.

| READ COMMITTED client | PID | Calls | p50 / p99 / max ms |
|---|---:|---:|---:|
| Parent | 1033 | 1,221 | 2.704 / 9.272 / 66.211 |
| Silver | 1032 | 1,130 | 6.248 / 12.704 / 37.086 |
| Gold | 1031 | 1,227 | 2.627 / 9.316 / 24.006 |

All 3,578 calls completed without errors. Times include explicit ACCESS SHARE NOWAIT on the partition tree or downstream table and the read transaction. The two writers' six ROW EXCLUSIVE NOWAIT acquisitions on PIDs 1046 and 1047 succeeded in median 0.735 ms and maximum 1.857 ms round trips. The separate source probe PID 1029 took both locks 1,738 times with a 100 ms lock timeout, p50 / p99 / max round trips 1.605 / 6.685 / 15.243 ms. These durations include client and execution overhead. They are not PostgreSQL wait durations.

### Retained snapshots

[The witness observation](repair/witness.log) shows a remaining 8 KiB page at 07:49:36 UTC with one dead tuple despite vacuum. PID 856 was computing statistics on the first generation with an older xmin than reader 2621. This is consistent with delayed removal, without proving an exclusive cause. The [next observation](repair/locks.log) records zero bytes and last autovacuum at 07:49:47, about 146 s after the second snapshot began. Reader 2621 still held AccessShareLock. The benchmark waited for zero before starting the five isolated cycles, so that wait is not measured change latency.

| Cycle | Parent ms | Silver ms | Gold ms |
|---|---:|---:|---:|
| 1 | 540.429 | 1,073.672 | 1,075.080 |
| 2 | 1,271.805 | 1,583.589 | 1,600.135 |
| 3 | 1,634.906 | 1,960.055 | 1,962.207 |
| 4 | 1,604.050 | 1,927.237 | 2,302.035 |
| 5 | 1,490.836 | 1,824.856 | 2,202.252 |

Each change produced two D and two I images, exactly one completed DIFFERENTIAL per graph node and no fallback. Each binary check used record_send and EXCEPT ALL in both directions in one repeatable-read transaction, reconstructing SET_KEY(branch, SCAN_KEY(satz_id)) independently for the parent. Both source cuts were covered and the consumers reached the same output boundary. Times are observed from commit, with consumers checked in sequence.

With both slots occupied, request 3 stayed unacknowledged. Reader 2621 was then the sole observed holder on ga.generations. Eight transactions per branch updated, deleted and reinserted keys with no growth. Four more native differentials completed. Ordinary advanced from 15 to 17 during 3.974 s of writes. The consumers drained by 6.877 s from start and the exact graph passed before release. The reader still saw its prior value.

The server logged 57 retirement failures on ga.generations with 55P03 between 07:49:47.849 and 07:50:58.321 and 12 explicit FULL deferrals at the slot limit. The retained reader was a sufficient blocker, sometimes alongside the verifying client. PID 5902 illustrates the sequence. It acquired the exclusive witness lock, failed the parent NOWAIT and continued to native maintenance. The driver's storage query PID 69 waited 5.657 ms behind that worker on relation 1778324. This is real instrumentation contention, separate from the three READ COMMITTED clients.

After release, the same queued request published once within 26.051 s including checks, with 13 more mixed transactions per branch. FULL 3 took 9,896 ms for bulk, 7,271 ms for indexing, 94 ms for one eight-image catch-up round and 8,019 ms for diff staging. Writers continued beyond its frozen cut. The graph drained within 27.932 s of release. Both source heads then equalled the parent frontier and both consumers reported 0/DD522728. The binary comparison passed, one real slot remained, no intent remained and the three receipt tuples (build, job, generation) were (1, 2, 1), (2, 41, 2), (3, 779, 3). No duplicate publication or starvation occurred within the budget. The pressure checks compare drained cuts, not every intermediate version.

### Plan, availability and resources

The replacement materialization plan for PID 1034 took 7,217.219 ms and still wrote 46,678 temp blocks. Each branch now has an initial sequential scan and 2,994 index scans returning two rows each on the heavy join, plus six singleton index scans. DELETE and INSERT took 2,703.887 and 1,671.266 ms. This supports the staged-key change but does not isolate the contributions of statistics and index separately.

All 48 measured writer relation-lock attempts succeeded without queuing (median 0.508 ms and max 2.062 ms round trips). The server recorded three transaction ShareLock waits on ordinary_src. PID 6121 waited 4.901 and 8.349 ms for 6120 and PID 6412 waited 7.194 ms for 6411. All were writer-to-writer. The separate 19.796 ms AccessExclusive wait from 5646 behind 5647 was on class 1262 object 0, not a target reader waiting on a table. No matched application wait behind FULL worker/helper pairs 1034/1036 or 6431/6432 appeared in the 1 ms server logs or approximately 20 ms lock polling. The parent maximum of 66.211 ms is an end-to-end observation, not evidence of a 66 ms exclusive-lock wait.

| Resource across this lifecycle | Observed |
|---|---:|
| Setup through final checkpoint WAL generated | 3,685,825,184 bytes |
| Sampled PGDATA / WAL / temp allocated peaks, 326 disk samples | 2,571,548 / 1,048,588 / 284,272 KiB |
| Cgroup memory peak including cache | 3,221,225,472 bytes |
| Database / WAL directory / temp SQL peaks, 140 samples across FULL 2 and 3 | 1,355,667,135 / 1,073,741,824 / 214,491,160 bytes |
| Change tables / two source buffers including indexes | 590,872,576 / 345,620,480 bytes |
| Visible source buffer rows / rows above observed pin | 11,992 / 11,988 |
| Registered leaf bytes including indexes / max slot charge | 500,908,032 / 805,306,368 |
| Final generation table / five indexes | 214,327,296 / 3,899,392 bytes |
| Final observed database cumulative temp write counter | 3,123,147,848 bytes |

[Disk samples](repair/operational-1797579912517265000/disk.tsv) include the snapshot and verification intervals otherwise absent from SQL polling. The memory high-water reached the container limit. There was no observed OOM termination. Autovacuum reached four workers. The final inventory found 971,825,152 bytes in mapped numeric files, no unresolved numeric names and 972,125,887 database bytes. The 300,735-byte difference is outside the mapped total, with file and size observations taken separately. Cumulative temp writes include verification work. Whole-buffer bytes bound storage at sampled instants and cannot identify the exclusive physical cost of pins.

**[Issue #1561](https://github.com/trickle-labs/pg-trickle/issues/1561) remains inconclusive.** Keep source waits attributable to FULL below 100 ms during snapshot and zero in phases 2–4. Keep reader AccessExclusive waits below 50 ms and require zero READ COMMITTED errors. The error count passed. Sub-millisecond waits, gaps, phase attribution and cumulative disruption are not fully resolved. The matched window and continuous traffic window differ. There is no paired locked timing control or continuous proof of 2.5× headroom. Unknown files still block automatic recovery. Stay at this scale and keep dispatch disabled.

### Review and checks

An independent agent inspected the overlay, ownership refusal and probe design, then reviewed the raw run and fault evidence. It confirmed the cycle counts, cuts, receipts, blockers, quarantine and disk maxima. Its recommendation was no-go with no independent rerun. The final source probe uses a bounded ordinary lock acquisition so a short Phase 1 conflict can be observed.

Local checks passed with just fmt, just lint, bash -n build.sh, python3 -m py_compile *.py, Ruff on the eight changed Python files and python3 -m unittest discover -s scripts -p 'test_*.py' (410 run including one platform skip). A broader exploratory Ruff check reported pre-existing import ordering in unchanged files. Only benchmarks changed. No unrelated runtime suites, larger runs, migration or production integration were attempted.

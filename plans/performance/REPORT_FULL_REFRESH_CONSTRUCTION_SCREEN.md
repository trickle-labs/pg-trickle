# Phase 4 · Five-lane construction under continuous writes

**26 December 2026 · NO-GO to reopen Experiment 1.** The 200K mixed pair verified and saved 4.47 seconds. The first 3.5M control hit the memory guard during exact verification. We have **zero complete large pairs**. The large construction comparison is inconclusive. The failed historical gate stands. This result neither rules out every same-heap schedule nor establishes a need to advance live independently.

[Approved scope](https://github.com/trickle-labs/pg-trickle/issues/1851#issuecomment-8089997762) · [Design and historical inputs](REPORT_FULL_REFRESH_SCHEDULE_ENVELOPE.md) · [Raw evidence and offline reproduction][raw] · [Results and failed traces][json] · [Qualification sequence](https://github.com/trickle-labs/pg-trickle/issues/1846)

## What ran

Three consecutive disposable Testcontainers, one at a time. The clock including preparation ran from 09:41:36 to 10:00:54 UTC, about 19 min 18 s of two hours. Each arm includes setup and verification in its 600 s cap. There were no retries. The remaining seven arms, including every large treatment and all warm or reverse-order comparisons, were cancelled. No campaign containers remained after teardown.

| Observed | Mixed serial | Mixed five lanes | Insert serial, unverified |
|---|---:|---:|---:|
| Seed rows → loaded | 200,000 → 250,949 | 200,000 → 250,949 | 3,500,000 → 3,551,000 |
| Whole arm through cleanup, s | 57.22 | 51.29 | 531.17 |
| Provision and handoff, s | 0.186 | 0.215 | 0.207 |
| Load including barriers, s | 6.394 | 2.867 | 94.709 |
| Index phase incl. checks, s | 4.065 | 3.096 | 63.849 |
| **Construction to commit, s** | **10.645** | **6.179** | **158.765** |
| Probe index / ANALYZE, s | 0.683 / 2.288 | 0.591 / 2.478 | 34.834 / 8.689 |
| Net rows / signed writer images per timed second | 4,974 / 4,994 | 5,012 / 5,032 | 5,001 / 5,001 |
| Snapshot handoff hold, ms | 55.7 | 59.2 | 60.1 |
| Upper estimate of snapshot age at last load commit, s | 6.45 | 2.92 | 94.77 |
| Binary differences, both directions | 0 / 0 | 0 / 0 | unknown |

All arms used source `f28cef3e04b97fc7bebab8a1a7d5404912882887`, pg_trickle 0.111.0, PostgreSQL 18.7, linux/amd64 on an arm64 Mac. The freshly built, revision-labelled image ID was `sha256:75795e745dd26118f190af57c6b0b9ce23da8b4927c55297572fbc32a7df3473`. This SQL fixture used the [historical generator](https://github.com/trickle-labs/pg-trickle/blob/6655a9bf2f4510ce53b4518eab6ee30fcaa654aa/benchmarks/full-refresh-availability/run.py) for the 92/8 computed UNION ALL, 61 data columns and dependent aggregate. Logged statement CDC, synchronous commit, fsync, full-page writes and logical WAL stayed on. Compaction was disabled. The large control restarted PostgreSQL before warmup. Combined source relations including indexes occupied 1.165 GB before warmup. Host cache state was uncontrolled.

Writers staggered 1,000-row batches every 200 ms combined, adding one update and delete per mixed batch. The two rates use completed batches during construction. Warmup was ten seconds. A separate post-snapshot update contributed two images. Six concurrent readers exercised frozen silver and gold. The unrelated 1 Hz stream advanced in all three builds.

## What five lanes changed

The only verified pair shows **1.723× overall, 34.5% of ideal five-way speedup**, with 2.230× load and 1.313× index-phase speedups. Treatment/control time ratios were 0.448 and 0.762. A single pair supplies no spread or estimate of large-scale efficiency. Serial DDL could already use two maintenance workers per index. The efficiency figure describes the schedule, not per-core scaling.

- Five range scans on each branch replaced the two sequential scans. Snapshot fan-out cost 44 ms. Open outer ranges absorbed warmup inserts. The last lane loaded 90,984 rows in 2.816 s against 39,987–39,996 in 1.470–1.534 s elsewhere. There were 21 loader observations waiting on relation extension. These samples cannot separate contention cost from skew or plan changes.
- Five simultaneous ordinary B-trees used 204 MiB maintenance memory each with nested workers off, against serial DDL with 1 GiB. The four reporting builds took 0.289–0.331 s apiece in parallel. The probe remained longest and ANALYZE alone consumed 40% of treatment construction. Compared with dividing all serial work by five, elapsed overhead was 4.05 s, including inherently serial work.
- The large serial reporting builds took 6.147, 4.371, 4.979 and 4.739 s. Even perfect overlap of those four behind an unchanged probe saves only 20.24 s. The load plan recorded 34.73 s of shared write I/O within 94.45 s of executor time. It would be unsafe to credit all lanes with independent bandwidth.

## Snapshot and resource evidence

The helper fenced both sources and buffers, exported a snapshot and committed the cut record after the builder imported it. In treatment the builder re-exported before writing. All five importers matched `3344:3344:`. The serial arms matched their own `3378:3378:` and `16215:16215:`. The driver registered allowed loader PIDs on the private heap. Offline checks match logged helper, imports, load, commit and sampled index PIDs. Index creation followed all load commits. All three reached the five-valid-nonunique-index, logged heap, replica identity FULL, trigger, owner and column checks.

The two small arms rebuilt the native result from snapshot-visible rows plus the first later preimage for each changed seed key. They compared complete binary records with branch-aware IDs by EXCEPT ALL in both directions, checked five index probes and unchanged live/gold metadata, and reconciled 104,314 and 81,245 committed images with CDC totals. This tests fixture consistency. Both sides share the extension's encoder. The superuser fixture with a private guard and frozen consumers does not prove production privileges, durable native retention, exact live content or recovery. No Shadow lifecycle ran.

| Resource or signal | Mixed serial | Mixed five lanes | Insert serial |
|---|---:|---:|---:|
| Mean sampled CPU cores during build | 3.76 | 4.36 | 4.69 |
| Highest sampled build memory, MB | 1,040 | 894 | 3,654 |
| Whole-arm cgroup high water, bytes | 1,813,573,632 | 1,681,395,712 | **8,589,938,688** |
| Peak sampled total CDC bytes | 42,860,544 | 33,398,784 | 345,964,544 |
| Build WAL LSN change / peak WAL files, MB | 175 / 336 | 155 / 336 | 5,382 / 4,312 |
| Logged builder temp files, MB summed | 37 | 0 | 527 |
| Peak sampled top-level temp, MB across arm | 390 | 390 | 5,511 |
| Largest sampled host free-space drop, GB | 1.33 | 0.83 | 15.21 |
| Max two-query reader / writer batch, ms | 13.85 / 67.83 | 13.83 / 98.16 | 1,348.95 / 599.25 |

Memory, CPU and WAL include competing work in the container. Decimal MB and GB above. Caps were 10 CPUs, 8 GiB memory including swap, 2 GiB shared memory, 1 GiB shared buffers and 64 MiB work_mem. Two checkpoint count increments occurred during the large build. Top-level temp sampling misses nested parallel sort files. Free-space deltas and VM observations do not certify a continuous 32 GiB aggregate peak including build cache. Sampling gaps reached 430 ms. No sampled writer or reader lock attributed to construction was found. A logged setup wait involved autovacuum before restart. Total latency cannot prove lock duration or the handoff and reader gates. No target cutover was attempted.

## Why execution stopped

Arm 3 started its full binary comparison at 367.329 s. Both record sets were materialized. At 526.499 s the cgroup peak reached exactly 8 GiB. At 527.666 s it recorded **8 GiB + 4,096 B**, with 8,585,080,832 B current, 1,445 max events and zero OOM kills. The monitor checked the peak once per sample and signalled the main thread at 527.668 s. The resulting `watchdog 30` is SIGUSR1 from that monitor. The 565 s time alarm had yet to fire. The monitor reacted after the recorded excursion and lacked advance memory margin. No waiver was applied. Shutdown terminated the comparison and four parallel workers. The peak is container-wide. The trace cannot attribute it solely to query allocations, cache or one backend.

The oracle returned **no verdict**. The writer log plus update imply 844,002 images. The final CDC count, index probes and metadata comparison were never obtained. The final buffer size divided by those images suggests 410 B/image, compared with 411 B/image in the verified arms. Neither the large input reconciliation nor a clean resource pass can be inferred.

## Implications for the schedule

**Conditional arithmetic, no treatment estimate.** The approved historical phase-ratio comparisons and absolute treatment projection are undefined. Applying the mixed ratio across sizes would ignore the change in skew, sort passes and checkpoint pressure. As an optimistic diagnostic, scale the unverified control's bulk by 25M / 3.551M, divide by five, and scale the unchanged row-probe index by the corresponding N log N factor of 7.951. Hide every other index behind it, hold setup and non-index work fixed and charge zero extra coordination. That gives **133.36 + 276.97 + 8.99 = 419.31 s** using unrounded terms. Even then, reaching 300 s would require the probe to take at most **19.83 s** on this fixture, 1.76× faster than observed. Five concurrent independent indexes supply no demonstrated mechanism for that gain. The actual treatment could have different I/O, worker counts and sort costs. This sensitivity is neither a lower bound nor a new gate.

**Headroom if both assumptions held.** Use the [approved recurrence](REPORT_FULL_REFRESH_SCHEDULE_ENVELOPE.md) with 300 s construction, 63,000 initial images, a two-image update, 0.5 s round overhead and a 300 s post-replay reserve. Charge 414 B/image, above observed averages, plus 65,536 B initial allocation. Count arrivals through the last apply for the conservative image budget and through the reserve for retention.

| In / assumed replay per s | Rounds / pending | Image margin | Pin margin | Time remaining after reserve |
|---|---:|---:|---:|---:|
| 5,000 / 11,000 | 8 / 7,308 | 2.156M | 349.2 MB | 944 s |
| 5,500 / 11,000 | 9 / 8,712 | 1.596M | 55.1 MB | 893 s |
| 5,000 / historical 7,675 | 10 / 27,728 | 0.613M | −289.7 MB | 635 s |
| 5,500 / historical 7,675 | 10 / 68,286 | −0.810M | −940.9 MB | 455 s |

The slower historical 6,587/s also fails both cases. See [all six calculations][json]. No replay rate, output diff, physical recovery, sustained service, publication or reader cutover guarantee was measured. Moving live would leave the candidate's construction, replay and oldest retention obligation unresolved. Phase 6–8 decisions stand.

**Decision.** Keep [Experiment 1 failed](REPORT_FULL_REFRESH_EXPERIMENTAL_QUALIFICATION.md) and Experiments 2–5 blocked in order, including independent physical crash recovery. Keep locked FULL as default and Shadow contained. No 25M run, production change or activation. A positive construction signal would still require separately reviewed complete build-to-cut evidence under unchanged gates.

**Smallest missing comparison.** Before spending again, require a plausible way to shorten the probe and a reviewed bounded oracle. A possible verification-only change is to merge two ordered streams by the fixture's unique source key, checking each complete binary record including identity. Demonstrate uniqueness on both sides or compare full multiplicities per key, handle NULLs and missing or extra keys, and force mismatch controls. Bound sorting, buffers and cancellation reserve before admission. No sampling or hash-only substitute. Any fresh matched large pair requires new owner approval. The unused arms confer no authority.

[raw]: ../../benchmarks/full-refresh-availability/results/1851-construction-20261226/README.md
[json]: ../../benchmarks/full-refresh-availability/results/1851-construction-20261226/analysis.json

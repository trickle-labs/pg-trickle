# Phase 4 · Admission for the first index-order pair

**BLOCKED before P→K.** The new time allowance makes the central estimate possible. Conservative admission still fails. In particular, the run files can fit on disk while their reread charges enough memory to exceed the 6 GiB ceiling. No database arm started. There was no guard trip in this review.

[Owner decisions](https://github.com/trickle-labs/pg-trickle/issues/1852#issuecomment-8091349329) · [Pinned protocol](REPORT_FULL_REFRESH_ROW_PROBE.md) · [Original construction evidence](../../benchmarks/full-refresh-availability/results/1851-construction-20261226/README.md) · [Stage A](../../benchmarks/full-refresh-availability/results/1852-probe-20261226/README.md) · [Admission archive and reproduction](../../benchmarks/full-refresh-availability/results/1852-index-order-admission-20261226/README.md)

## Why the memory forecast fails

The new verifier bounds its own address space. Its two sets of sorted runs are also read through the filesystem. In the executed `verify.c`, spill syncs and advises discard after **writing** each run. During the merge, `advance` reads to EOF. Consumed pages can remain charged until reclaim or removal. There is no measured bound on that charge. Giving guaranteed credit for a discard hint or assuming immediate reclaim would violate the protocol.

| Retained comparison | Scratch B | Cgroup file low → high B | Rise / scratch |
|---|---:|---:|---:|
| A1 snapshot | 108,781,410 | 254,910,464 → 363,450,368 | 99.8% |
| A2 snapshot | 384,529,088 | 596,193,280 → 975,171,584 | 98.6% |
| A2 frozen silver | 306,519,340 | 591,773,696 → 889,839,616 | 97.2% |

These are **sampled changes in group-wide file accounting**. They include shmem and other activity. They cannot identify individual pages or prove the cause of the historical first scan. The reducer aligns the first watcher sample to the first host observation, excludes the first 100 ms to avoid prior checks and includes 100 ms after completion for sampling lag. The A2 snapshot high is about 18 ms beyond its aligned end. Its in-window samples already reach 936,751,104 B. The shorter A1 silver interval gives only 73.7%. Use the range for sensitivity, never as a deterministic cache coefficient.

For the previous actual cut of 3,551,000 rows, allow **5,444,381,249 B** combined run payload using the higher observed mean of 766.5983 framed bytes per row. Reserve 1 GiB for populated shared buffers and 512 MiB for outside helpers. Add only the incremental scratch charge, excluding backend, verifier and kernel overhead in this deliberately favorable calculation. With fraction f resident, aggregate = 1.5 GiB + f × payload.

- Before overhead, **f must stay below 88.75%** to keep the group below 5,632 MiB and the aggregate within 6 GiB. At 75% the estimate is 5.30 GiB. At 90% it is 6.06 GiB, at the A2 snapshot ratio 6.50 GiB and at full charge 6.57 GiB. The same check fails at full charge for the 5.369 GB silver runs. Sequential reuse avoids adding the two sets.
- Even without a full GiB of resident buffers, full scratch charge leaves only 461 MB for everything in the group. A2 already showed 770 MB current at the snapshot file low. Reclaim could change the outcome. The data give no safe upper bound below the stop.
- Peak recorded merge RSS was 70,512 KiB against a 256 MiB address-space cap. The original large construction reached 3,653,615,616 B sampled current and 3,682,250,752 B reported peak in indexing. These occur in different phases. None should be added wholesale to a later merge.
- Keep the no-swap 6,656 MiB group cap, 512 MiB outside reserve, 384 MiB controller stop and 8 GiB absolute ceiling. The largest adjacent file-counter rise across the examined windows was about 2.72 GB/s. Even 100 ms at that observed rate represents 272 MB, before read-ahead, outstanding allocations and cancellation. It is no upper bound. The 1 GiB gap between warning and group limit cannot be counted as acceptance headroom. Small COPY rollback and teardown do not establish a worst large-merge drain. No large peak or cancellation guarantee is claimed.

## Wall-clock admission per arm

Both orders are charged the same sum. No advance credit for an ordering win. Times below are seconds. The previous large fixture recorded 208.389 s to construction, including the ten-second warmup. Its initial connection was at 4.716 s. The split of fixture generation and restart is approximate from setup checkpoint and restart logs. Provision, load, statements and residual use the recorded serial phases. Omit only sc2–4 for this diagnostic.

| Activity | Reference | Stress |
|---|---:|---:|
| Initial startup / fixture / restart and readiness / warmup | 4.716 / 190.300 / 3.373 / 10 | same |
| Provision and fence / serial load | 0.207 / 94.709 | same |
| P / K | 34.834 / 6.147 | same |
| ANALYZE / identity, checks and commit residual | 8.689 / 0.090 | same |
| Setup and construction uncertainty | 0 | 35.306 |
| Exact snapshot / silver / gold | 147.12 / 145.85 / 36.87 | same |
| Verification scaling uncertainty | 0 | 65.968 |
| Independent reference scans | 21.6 | 90 |
| Lookup windows, controls and result comparisons | 45 | 45 |
| CDC and frontier / availability review / incremental instrumentation and evidence | 5 / 2 / 10 | same |
| Cancellation and teardown reserve | 35 | 35 |
| **Total against 900** | **801.50** | **971.18** |

The 865 s work alarm leaves **182.10 s** after 353.064 s to commit and the full 329.84 s verifier forecast. Previous verification allowance was 211.94 s *before* the three checks. The reference total now fits by 98.50 s. The stress case misses by 71.18 s. Neither is a runtime measurement.

- Snapshot, silver and gold use the slower combined rates of 37.01, 36.81 and 20.60 MB/s from A. The 20% contingency covers uncertainty from up to about 41 runs instead of three, linear searches of run heads, I/O and spills. The 10% setup and construction sensitivity accounts for cold restart, mount and checkpoint variation. These are planning sensitivities with no fitted probability.
- The archived B loop requests 3 sizes × 3 mixes × 2 orderings × 2 branches = 36 key sets. Each has four shapes, default and forced, first and warm, giving 576 timed plans and 144 reference comparisons. One reference heap pass per set at 0.6 s roughly scales A2's 42 ms simple key filter by row count. A join may cost much more. The 2.5 s sensitivity uses the previous faster second index scan as an I/O comparison only. The 45 s planning allowance corresponds to about 17 µs per key across 2.64M timed and comparison-side requests including fixed costs. No large lookup rate is known. CDC, availability and evidence allowances are incremental review costs. Existing in-band monitoring is in historical times. Even eliminating every reference scan from the stress case leaves under 19 s spare. Time uncertainty is separate from the memory veto.

## Storage, retention and execution review

- The archived frames give total bytes, without individual maxima. An offline reconstruction of the fixed generator and ID escapes reproduces **both** frozen silver totals exactly. A contiguous insert cut gives 2,719,989,057 B per side and a 768 B maximum including framing. The upper envelope uses 768 B for every row regardless of interleaving. The calculation starts from 62 fields, record and run framing, a maximum 43-byte ID, two numeric payloads of at most 12 bytes each and the fixed projected text. Extra nonzero key octets remove zero escapes. Missing base-10000 digits save two bytes each. Gold uses at most 122 B framed for this bounded grouping. Keep the larger approved gold time estimate. No per-row maximum was actually sampled in B.
- With a 64 MiB arena and 262,144 offsets, expect about 41/40/6 runs per side for snapshot/silver/gold, well within 64. Even 768 B × 3,551,000 fits the 3 GiB per-side cap. With serial PostgreSQL temp below 1 GiB, run metadata and reused scratch fit 7 GiB on this projection. A2's logged gold spill was 11,829,248 B. Linear scaling gives about 207 MB, with additional passes possible. Keep the 1 MiB record rejection and all allocation guards.
- Historical stopped PGDATA was 9,842,308,038 B including 4,294,967,296 B WAL. Private heap main segments totaled 1,264,672,768 B. Retain the entire historical index footprint for sizing. The historical construction generated 5,382,327,288 WAL bytes and retained up to 4,311,744,512 B in sampled files. Stress at 10% more generated WAL is 5.92 GB. No replication slot or extra WAL retention is authorized. Retention above the former peak remains possible.
- The writer stop is final timed commit, followed by drain. A longer read-only check keeps existing history pinned but earns no extra writer interval. Historical receipt was 844,002 signed images and 345,964,544 B pinned. For 110% of the two-index build at 5,500/s plus 63,002 initial and probe images and two outstanding 1K batches, reserve 941,002 images and 389,640,364 B at 414 B/image plus 65,536 B. Do not run writers for 900 s. At 5,500/s that would exceed 5M including the initial gap and breach the 1.8 GiB stop before the 2 GiB limit.
- Substitute peak retained WAL and add 800 B per additional source/CDC image, both worst-width run sets for one check, 1 GiB PG temp and 256 MiB evidence. This gives 16,733,198,534 B on the 18 GiB quota volume, only 447 MB below the 2 GiB free stop. WAL variability, filesystem overhead, outstanding writes and cleanup could consume that remainder. No proven storage clearance. Keep 23 GiB host growth and 2 GiB VM growth stops, combined below 26 GiB and the 32 GiB envelope. The host had over 230 GiB free, VM over 690 GiB free and 14.2 GiB available RAM. The historical 2.5× live requirement is 4,107,612,160 B. No new fixture was allocated.
- The reviewed external harness has the intended serial barrier and P→K / K→P order. Its old absolute deadline and gate files give no new authority. It checks default result sets separately from timed plans. Before use it would need a fresh pin, explicit forced-path and returned-occurrence verification, and bounded retained-WAL attribution where available. No measurements of workers, waits, checkpoint timing, plans or exact results exist for B. The read-only capacity check did not start PostgreSQL.

## Decision boundary

The first scan remains **unresolved**. P first was 34.834 s and K second 6.147 s historically. There is no K first or P second. Probe saving, transfer, net saving, paired time through commit and lookup regression are undefined. Sampled write waits do not establish causality.

Using only the old unverified 3.551M denominator and unchanged 8.779 s checks, ideal five-way loading gives 19.828 s for all DDL under absolute scaling and 8.672 / 12.127 s under the two historical ratios. The proposed complete path is K + max(P, max(sc2,sc3), min(sc2,sc3)+sc4) plus contention and gaps. Even the carried reporting waves alone are 9.111 s. None of those conditional projections constitute an order test. No new lookup ratio g is available for μ′ = μ / (1 + f(g−1)). The 300 s and 11K/s screens remain assumptions. No measured replay or new feasibility verdict.

The smallest useful next step is a separately approved **file-only** test of bounded merge reread residency and cancellation at the projected run count, using the same exact framing and guard. Require measured margin and a defensible whole-arm lookup allowance before any new database request. No automatic retry or reverse pair. Experiment 1 remains FAIL. Experiments 2–5 remain BLOCKED. Physical crash recovery remains independently mandatory. Locked FULL stays default and Shadow FULL contained.

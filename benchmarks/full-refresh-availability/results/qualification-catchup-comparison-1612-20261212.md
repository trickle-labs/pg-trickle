# #1612 catch-up comparison and bounded next decision

Analysis date: 2026-12-12. This compares the previously converged insert-shadow
attempt with the latest 20-round failure using their retained round telemetry
and the published credential-free summary. No workload was started for this
analysis.

## Result in brief

The latest attempt shows a shrinking sequence of catch-up windows, but it did
not meet the exact 10,000-row convergence test within 20 progressing rounds.
Its final applied window fell from 148,000 to 43,000 rows over five rounds,
while wall time fell from 21.005 s to 6.988 s. Every progressing round advanced
the writer-fenced frontier, including a zero-output round. The sequence is
consistent with continued convergence; it is not an exact residual-backlog
series.

The latest build began catch-up with a smaller first CDC-window estimate than
the earlier attempt (5.739M vs. 6.340M). It nevertheless applied 5.434M more
rows because catch-up ran about 20.2 minutes longer while writers continued at
nearly the same rate. Catch-up wall throughput fell about 14.2%. The available
records do not establish why the per-row catch-up cost rose.

An additional ten rounds could plausibly reach the unchanged threshold if the
observed shrinkage continues. That alone does not justify another full-scale
attempt: the latest exact signed diff was never staged, the 25M image limit has
little apparent margin relative to the 23.461M catch-up output, and the
remaining build-time budget was already shorter than the previous 55.4-minute
Phase 3.5 run. Keep the 20-round profile active pending an owner decision.

## Attempts and conditions

| Measure | Earlier attempt: converged | Latest attempt: failed closed |
|---|---:|---:|
| Catch-up start / build result | 14 progressing rounds; converged on round 14 | 20 progressing rounds; `SHADOW_CATCHUP_NONCONVERGENT` |
| Bulk build / indexes | 756,047 / 543,638 ms | 665,579 / 509,065 ms |
| First CDC-window input estimate | 6,340,397 | 5,739,075 |
| CDC input estimates / applied delta rows | 18,026,960 / 18,027,002 | 23,461,382 / 23,461,002 |
| Progress-round wall time sum | 2,348,591 ms | 3,560,350 ms |
| Catch-up elapsed denominator | 2,348,928 ms, recorded | 3,561,842 ms, derived as build elapsed less bulk and index time |
| HeldBack events / cumulative event duration | 6 / 144 ms | 7 / 213 ms |
| Catch-up pin high-water | 7,454,187,520 bytes | 9,695,092,736 bytes |
| Remaining build-time budget at end | 198,656 ms at 7,001,344 ms total build elapsed | 2,463,514 ms at 4,736,486 ms total build elapsed |
| Phase 3.5 reached? | Yes; failed closed after 3,321,970 ms at the 5M production cap | No; signed diff and optimized Phase 3.5 runtime are unknown |

Both runs used PostgreSQL 18.7, two insert writers targeting 5 transactions/s
total, fixed 1,000-row insert batches, the same 20-progress-round shadow
qualification configuration, 7,200-second build limit, 16-GiB pin limit, and
10,000-row convergence threshold. Captured PostgreSQL planner settings match:
`work_mem=64MB`, `shared_buffers=1GB`, `maintenance_work_mem=1GB`,
`max_parallel_workers=16`, `max_parallel_workers_per_gather=4`,
`track_io_timing=on`, `jit=on`, and `synchronous_commit=on`. This removes a
configured planner-setting difference; it does not establish that host
scheduling, CPU pressure, cache state, or unrelated machine activity matched.

## Progressing-round records

Each cell below is `CDC input estimate / applied delta rows / round wall ms /
pending probe`. A probe value of `10,001` means the exact probe returned its
10,001-row lower bound and saturated. It does not mean the backlog was exactly
10,001.

| Progress round | Earlier attempt | Latest attempt |
|---:|---|---|
| 1 | 6,340,397 / 6,340,002 / 804,418 / 10,001 | 5,739,075 / 5,739,002 / 791,974 / 10,001 |
| 2 | 4,016,301 / 4,017,000 / 526,378 / 10,001 | 3,907,063 / 3,907,000 / 574,353 / 10,001 |
| 3 | 2,625,024 / 2,625,000 / 348,237 / 10,001 | 2,914,259 / 2,914,000 / 445,929 / 10,001 |
| 4 | 1,757,086 / 1,757,000 / 253,759 / 10,001 | 2,217,720 / 2,218,000 / 348,493 / 10,001 |
| 5 | 1,280,085 / 1,280,000 / 175,522 / 10,001 | 1,735,101 / 1,735,000 / 304,679 / 10,001 |
| 6 | 853,067 / 853,000 / 110,632 / 10,001 | 1,491,058 / 1,491,000 / 241,176 / 10,001 |
| 7 | 547,000 / 547,000 / 61,183 / 10,001 | 1,176,027 / 1,176,000 / 193,187 / 10,001 |
| 8 | 288,000 / 288,000 / 27,805 / 10,001 | 945,072 / 945,000 / 155,395 / 10,001 |
| 9 | 137,000 / 137,000 / 16,022 / 10,001 | 797,007 / 797,000 / 132,012 / 10,001 |
| 10 | 77,000 / 77,000 / 9,096 / 10,001 | 679,000 / 679,000 / 102,655 / 10,001 |
| 11 | 46,000 / 46,000 / 6,557 / 10,001 | 514,000 / 514,000 / 81,583 / 10,001 |
| 12 | 30,000 / 30,000 / 4,566 / 10,001 | 395,000 / 395,000 / 56,413 / 10,001 |
| 13 | 17,000 / 17,000 / 2,532 / 10,001 | 0 / 0 / 41 / 10,001 |
| 14 | 13,000 / 13,000 / 1,884 / 8,000 | 264,000 / 264,000 / 34,805 / 10,001 |
| 15 | — | 209,000 / 209,000 / 29,443 / 10,001 |
| 16 | — | 148,000 / 148,000 / 21,005 / 10,001 |
| 17 | — | 132,000 / 132,000 / 18,191 / 10,001 |
| 18 | — | 83,000 / 83,000 / 11,688 / 10,001 |
| 19 | — | 72,000 / 72,000 / 10,340 / 10,001 |
| 20 | — | 43,000 / 43,000 / 6,988 / 10,001 |

All 14 earlier and all 20 latest progressing events advanced their recorded
frontier. Latest round 13 advanced its frontier despite applying zero rows; it
is a progressing round under the existing definition and remains counted.
HeldBack events did not advance the frontier, were not counted as progressing
rounds, and did not sample the pending probe. Their recorded total wall time
was only 144 ms earlier and 213 ms latest, so HeldBack event duration does not
explain the 1,211-second difference in progressing-round time. Uninstrumented
time within progress-round totals was 34.808 seconds earlier and 77.396 seconds
latest; its cause is not identified by the current telemetry.

## Throughput denominator reconciliation

The old JSON field `applied_rows_per_second` divides applied rows by
`shadow_apply_ms`; it is SQL shadow-mutation throughput, not whole-round or
end-to-end throughput. The latest summary's 19,100.8 rows/s is the median of
that per-round metric. The numerator and denominator are per event; medians
below are the median of progressing-round values. Weighted rates are
`sum(numerator) / sum(denominator)`.

| Metric | Denominator / aggregation | Earlier | Latest |
|---|---|---:|---:|
| End-to-end catch-up applied rate | Applied rows / catch-up elapsed, including observed wait and overhead | 7,674.6 rows/s | 6,586.8 rows/s |
| Progress-round wall applied rate | Applied rows / sum of progressing `round_ms` | 7,675.7 rows/s | 6,589.5 rows/s |
| SQL shadow-apply rate, median | Per round: applied rows / `shadow_apply_ms`; then median | 24,438.7 rows/s | 19,100.8 rows/s |
| SQL shadow-apply rate, weighted | Sum applied rows / sum `shadow_apply_ms` | 23,800.4 rows/s | 20,442.7 rows/s |
| Incoming committed CDC, median | Per round: committed writer transactions × nominal 1,000 CDC rows / `round_ms`; then median | 4,764.9 rows/s | 4,950.7 rows/s |
| Incoming committed CDC, weighted | Sum nominal rows from committed writer transactions / sum progressing `round_ms` | 4,909.8 rows/s | 4,956.0 rows/s |
| CDC arrival estimate, median | Per round: CDC input estimate / interval between frontier timestamps; then median | 4,933.6 rows/s | 4,976.0 rows/s |
| CDC arrival estimate, weighted | Sum CDC input estimates / sum frontier-window milliseconds | 4,942.7 rows/s | 4,961.3 rows/s |
| Round-wall CDC input estimate, median | Per round: CDC input estimate / `round_ms`; then median | 7,584.1 rows/s | 6,574.8 rows/s |

The CDC arrival and round-wall input metrics are estimates, not net backlog
drain. The incoming-writer estimate uses observed committed transaction logs
and the configured batch size. The historical diagnosis's approximately
7,711-row/s median is not reproducible from the retained earlier
`round-metrics.json`; the exact median of its saved round-wall CDC input metric
is 7,584.1 rows/s, while the weighted rate is 7,675.6 rows/s. Preserve the
historical statement but use these calculations for new decisions.

The harness now emits unambiguous names for SQL apply throughput,
progress-round wall throughput, and estimated CDC input per round. The
historical raw JSON is not rewritten.

## Why the latest attempt needed more work

The first latest input window was about 9.5% smaller. But at similar weighted
writer rates the longer latest catch-up admitted about 17.645M nominal
committed rows, versus 11.531M earlier. That is about 6.114M more incoming CDC
rows. Total processed CDC estimates therefore rose from 18.027M to 23.461M.
The progressing-round wall grew from 2,348,591 ms to 3,560,350 ms, about
51.6%, while applied rows grew about 30.1%; this lowered applied wall rate
about 14.2%.

Measured phase sums locate the repeated work:

| Phase | Earlier time / share of progress-round wall | Latest time / share | Per-row observation |
|---|---:|---:|---|
| CDC staging | 215,405 ms / 9.17% | 370,185 ms / 10.40% | 11.95 → 15.78 µs per CDC input estimate |
| DVM generation | 223 ms / 0.01% | 319 ms / 0.01% | Not a material elapsed-time target |
| Bounded-source processing | 0 ms | 0 ms | No bounded source selected in either attempt |
| Delta materialization | 1,340,955 ms / 57.10% | 1,965,121 ms / 55.19% | 74.39 → 83.76 µs per applied row |
| Shadow application | 757,423 ms / 32.25% | 1,147,648 ms / 32.23% | 42.02 → 48.92 µs per applied row |
| Other round wall time after subtracting the measured phases above | 34,585 ms | 77,077 ms | Not attributed by current phase metrics |

Delta materialization is the largest measured recurring cost. Captured
delta-plan temp blocks increased from 29,322,696 read / 29,261,473 written to
36,401,642 read / 36,314,064 written (8-KiB blocks accumulated across plan
records); these totals are not simultaneous disk peaks. Catch-up plan-record
counts and shared-buffer reads differ between attempts, but the plan-record
counts do not prove different plan shapes. Both runs have the same captured
planner settings. The latest peak temporary directory was 7,553,234,742 bytes
before Phase 3.5; the earlier 46,716,230,864-byte peak included its long
Phase 3.5 spill and is not a like-for-like catch-up comparison. The available
resource capture lacks continuous CPU and memory telemetry, so pressure or
external scheduling cannot be assigned as the cause of the higher per-row
cost.

Other retained resource and plan summaries show: cumulative WAL generation was
45.001 GB earlier and 54.899 GB latest, while peak retained `pg_wal` was
4.295 GB and 4.312 GB respectively. Database peaks were 62.214 GB and
62.683 GB. The earlier 46.716-GB temp peak and 122.4-GB host-growth peak
include Phase 3.5; the latest 7.553-GB temp peak and 72.946-GB host-growth
peak stop before Phase 3.5, so those peak values are not directly comparable.
Pin high-water rose from 7.454 GB to 9.695 GB. The source-writer p99 was about
954 ms earlier and 333.8 ms latest; silver-reader p99 was 3.785 s and 4.09 s.
These workload differences are observations, not evidence of which resource
caused slower catch-up.

The plan parser recorded 1,768 earlier and 1,008 latest catch-up analyzed
buffer plan records, 14 vs. 19 delta-materialization records, 26 vs. 38
shadow-application records, and 16 vs. 35 CDC-staging records. Aggregate
shared reads were 969,933 vs. 1,183,284 blocks for CDC staging and 45,545 vs.
63,989 blocks for shadow application; extracted delta-plan summaries reported
zero shared reads in both attempts. Counts aggregate many plan records and do
not prove a plan-shape change. The separate Phase 3.5 narrow-row matching
optimization was not used by the catch-up path and its full-scale performance
was not reached in the latest run.

The low measured DVM-generation and bounded-source costs give little reason to
optimize planning or #1552 source staging. Shadow application is a secondary
cost. Delta materialization is the highest-value future investigation, but the
current plan records do not identify a single redundant operation that can be
removed without changing DVM correctness or transaction semantics. Do not
change the algorithm or memory limits speculatively. The 20K-row Phase 3.5
EXPLAIN comparison remains bounded evidence: the narrow path removes sort and
window work, while dense changes read more shared blocks. It does not predict
25M Phase 3.5 duration or temporary storage.

## Backlog probe interpretation and bounded diagnostic option

`count_pending_cdc_rows_above` executes a `LIMIT threshold + 1` probe on each
frozen source's indexed CDC buffer and stops once the aggregate exceeds
10,000. It returns an exact count through 10,000 and the exact lower bound
10,001 when saturated. It runs after applying a new writer-fenced frontier,
and the query counts committed buffer rows above the fence. Thus it measures
post-fence work present at probe time, including writes that committed while
that round's delta was being materialized and applied. At the latest terminal
round duration (6.988 s), the weighted nominal writer rate alone corresponds
to about 34.6K row images during a round. A saturated 10,001 probe is therefore
compatible with a shrinking catch-up window; it cannot tell whether the
unprocessed window is 11K or hundreds of thousands. Nor is applied output
cardinality an exact count of that remaining work.

Do not change the exact convergence decision or its 10,000-row threshold. A
bounded diagnostic candidate is an additional read-only index probe, capped
at 100,001 rows across all frozen sources, only on later progressing rounds
(for example every fifth round) when the exact probe has saturated. It would
report either an exact count through 100,000 or a lower bound `>100,000`, with
sample duration and a clear saturation flag. It must run separately from the
convergence decision and must never authorize cutover. The existing indexed
`lsn` predicate and aggregate early exit can bound work; a focused SQL plan and
latency check is still needed before enabling it because this query is not
currently captured in `auto_explain` and its overhead has not been measured.
No backlog-probe behavior was changed in this update.

## 30-round ceiling and 25M image-cap risk

At the 20-round failure, 2,463,514 ms (41 min 3.5 s) remained under the
7,200-second build limit, and the 16-GiB pin limit had 7,484,776,448 bytes
remaining. The latest ten progressing rounds took 270,497 ms in total; the
last round took 6,988 ms. If another ten rounds behaved like those ten,
catch-up alone would add about 4.5 minutes. This arithmetic is an observed
scenario, not a bound: sustained writes, longer rounds, resource variation,
and probe/commit overhead could raise the cost. At the observed final output
rate, measured catch-up service exceeded the incoming nominal rate, which
supports a plausible contraction if conditions persist. The exact 10,000-row
probe remained saturated, so actual convergence is not established.

The previous Phase 3.5 took 3,321,970 ms (55.4 minutes). The newer narrow
Phase 3.5 implementation did not run at full scale in the latest attempt.
After ten additional rounds, the historic Phase 3.5 duration would exceed the
remaining build budget; its new full-scale duration is unknown. The latest
attempt also applied 23,461,002 delta rows. The arithmetic difference to the
25,000,000 cap is 1,538,998 rows, but applied delta rows are not the signed
live-to-shadow image count and this is not measured cap margin. The exact
signed diff was not measured. Additional catch-up and source arrivals could
change it, and the 25M cap remains aggregate and fail-closed. Do not increase
it automatically.

Recommendation: present 30 progressing rounds as a plausible bounded
qualification-only candidate for owner decision, while retaining the current
20-round production and qualification setting until approved. A 30-round
ceiling is the least risky way to test the observed trend because it does not
alter writer fencing or convergence semantics. It is not sufficient by
itself to justify another full-scale attempt under the existing 7,200-second
and 25M-image profile. Before another attempt is justified, owners must accept
the residual Phase 3.5/time and signed-image risks and the run must retain all
existing fail-closed limits and correctness gates.

## Availability and storage evidence

Availability remains **INCONCLUSIVE**. The latest sampler recorded 185 source
writer relation-extension sample rows: 53 were classified as writer-to-writer
contention with blocker identities, and 132 had unresolved attribution with
no blocker identity. These are sample rows, not distinct wait events. No
refresh-attributable blocker was established. PostgreSQL logs preserve three
completed writer-to-writer extension waits (58.688 ms in BUILDING, 60.160 ms
and 78.600 ms in CATCHING_UP). The approved policy keeps ordinary writer
contention visible and requires uncertain attribution to remain INCONCLUSIVE.

To resolve the 132 unresolved sample rows, the next bounded capture should
record a stable wait-sample ID and timestamp, waiter PID/application/query ID,
relation OID and `pg_locks` lock tag/mode, `pg_blocking_pids`, blocker PID,
application and backend type, plus transaction/query start and the active
shadow build ID/generation and phase. The current build phase alone is not
proof that the shadow worker caused a wait. Preserve PostgreSQL log records
for waits that are shorter than the sampler interval.

The published latest summary incorrectly said that no Docker VM root time
series was recorded. The private coordinator artifact actually contains
3,392 samples: 2,826 host-data-filesystem samples and 566 `docker-vm-root`
samples, one marked `starting` and 565 usable. Docker VM-root free bytes were
912,993,501,184 initially, 912,960,557,056 at the minimum, and
912,976,134,144 at the last sample. The host-data boundary minimum in that
coordinator series was 488,954,331,136 bytes. The coordinator watchdog ran,
enforced both boundaries, and recorded no watchdog errors or stop trigger.
This is an evidence-summary omission, not a monitoring gap.

The VM measurement is `df -B1 -P /` inside the exactly labeled qualification
container. It observes the VM-backed container root filesystem; it is not a
direct measurement of Docker Desktop's virtual-disk file allocation. Preserve
that boundary when interpreting its capacity.

## Evidence integrity and next decision

The latest private raw manifest verified all 52 listed files (53,284,325
bytes) and all 22 compressed files. It remains private. The earlier historical
manifest still has one mismatch for the mutable plan document; that historical
entry is not rewritten. The credential-free attempt summary remains the public
result record, with an additive correction appended there for its throughput
label and VM-disk time series.

No full-scale qualification is recommended now. First obtain an owner decision
on whether to prepare a qualification-only 30-round profile, retain the exact
25M aggregate image cap, and gather bounded probe-cost evidence. Even if 30 is
approved, a subsequent single-arm attempt must remain separately authorized.
The Phase 3.5 signed diff, cutover, exact frontier oracle, five downstream
differential cycles, and full availability result are still unqualified.

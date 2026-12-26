# Phase 4 · File merge passed, index-order control stopped during setup

**Suspend this construction investigation.** The final file-only check passed on the measured storage path. The conditional index-order control lost mandatory monitor continuity during fixture creation. No valid pair exists. The comparison is inconclusive. There is no evidence here that the scan moved, stayed with the probe, or became cheaper.

[File-only results and reproduction](../../benchmarks/full-refresh-availability/results/1852-file-merge-20261226/README.md) · [Control evidence and reproduction](../../benchmarks/full-refresh-availability/results/1852-index-order-control-20261226/README.md) · [Previous admission stop](REPORT_FULL_REFRESH_INDEX_ORDER_ADMISSION.md) · [Required lookup and construction contract](REPORT_FULL_REFRESH_ROW_PROBE.md) · [Owner decision record](https://github.com/trickle-labs/pg-trickle/issues/1852#issuecomment-8091349329)

## What the verifier demonstrated

The owner authorized one final 30-minute file-only diagnostic followed conditionally by a single safe pair. The file test used 6m03s through local sealing. Docker initially rejected the disposable APFS mount before any verifier process ran. One actual file workload ran on the shared host directory with bounded run writes. No database ran during that diagnostic.

The single strategy added a discard request for each fully consumed 1 MiB read window and the remaining tail at EOF. The comparator retained the same binary framing, full comparison, duplicate handling and 64-run per-side limit. Tests included reordered equality, multiplicity changes, a wide trailing byte, NULL versus empty, truncation and an external interruption after the merge crossed 500,000 pairs. The comparator exited with 143 and cleanup finished 79 ms after the signal. The interrupted pass produced no equality result.

| File check | Result |
|---|---:|
| Rows on each side | 3,551,000 |
| Run files | 41 + 41 |
| Combined run bytes | 5,439,978,114 |
| Missing / extra | 0 / 0 |
| Full generation, sort, write, reread and comparison | 65.693 s |
| Verifier RSS peak | 68,760 KiB |
| Sampled group file maximum | 92,647,424 B |
| Group high water including generator and monitoring | 153,669,632 B |
| Group plus 512 MiB outside reservation | 690,540,544 B |

The measured file charge was about 1.7% of run bytes. This is evidence on one path without a simultaneous server. The ordinary shared directory and the quota-backed database volume differ. No eviction guarantee, causal A/B effect size, database verification time or large PostgreSQL compliance follows. Retain the comparator for future qualification, with independent admission on any new storage path. This closes the verifier investigation.

## Conditional pair and first failure

The admission calculation retained all 329.84 s of the earlier verification forecast and added 52.83 s for uncertainty. It retained 10% setup and construction contingency and replaced 36 separate reference scans with one full independent scan over the union of the requested keys, after exact snapshot verification. Both point checks, 36 window sets, 576 first/warm plans and 288 exact comparisons remained scheduled. The conservative estimate was **895.65 s per arm including 35 s for teardown**. The new exposure was close to the limit. No change to a production or qualification budget.

The control used driver SHA-256 `a0a430f27839f9148038aa363c9c1867027a4156f16e4019ffc13dd5f9059271`, PG 18.7 and pg_trickle 0.111.0 from `f28cef3e04b97fc7bebab8a1a7d5404912882887`, pinned image `sha256:75795e745dd26118f190af57c6b0b9ce23da8b4927c55297572fbc32a7df3473`. The 3.5M seed-1561 fixture used a new 18 GiB APFS quota volume visible to Docker. The first mount failed a preflight visibility check and was discarded. No PostgreSQL attempt was replaced.

1. During setup the separate psql session creating `source_freshness_a_1` acquired ShareLock after **52.254 ms** behind autovacuum. The driver set 25 ms for the later coordinator, helper and builder, but omitted the setup connection. This misses the requested lock budget and is an independent limitation. It was discovered from retained logs. No offered source writer had started. The log does not establish why the subsequent sampling gap occurred.
2. The last of 7,736 samples was **186.160 ms** after its predecessor, above the required 100 ms maximum. The next-largest interval was 83.455 ms. The guest guard stopped and the host recorded `lost monitor` at 202.593 s. The watchdog interrupted setup and the driver exited 1. Fast shutdown terminated psql and workers. Cleanup logged at 203.009 s. No restart, warmup, private load, sc0, sc1 or verifier execution was reached.
3. The reported group peak was 3,018,592,256 B, or 3,555,463,168 B with the outside reservation. Max and OOM counters were zero. This was a sampling failure. A favorable peak cannot cure the loss of monitoring. The quota had at least 10,967,269,376 B available in host samples. The container was confirmed absent. After copying and comparing all evidence, stale VM handles required forced detach of the dedicated volume. No database volume remains.
4. The treatment was never admitted. No retries or replacement arms. The new 45-minute ceiling included 5m28s of preparation, one interrupted 203 s control and evidence closeout. The 900 s per-arm allowance did not expire. Timing and verification outputs for diagnostic construction are absent.

## Decision

The original large control remains the only basis for sensitivity. At 3.551M rows and ideal five-way loading, the absolute DDL allowance is 19.83 s. The historical allowances are 8.67 and 12.13 s. Even before charging K, sc0 and interference, the carried sc2–4 waves cost 9.11 s, about 0.44 s more than the tightest allowance. The proposal therefore has no demonstrated all-five path. None of these modeled durations is an immutable lower bound.

Probe improvement, K transfer, net savings, paired commit times and lookup ratios are undefined. The 300 s construction and 11K images/s service assumptions remain screens only. No replay, integrated testing, publication, production change, Shadow activation or 25M campaign occurred.

Stop incremental scheduling and verifier work. Return the unresolved trade-off to the owner for architectural reconsideration. An instrumentation failure cannot disprove the PostgreSQL heap contract. Experiment 1 stays FAIL and Experiments 2–5 BLOCKED. Physical recovery remains independently mandatory. Phase 6 stays deferred. Locked FULL remains default and Shadow FULL contained.

The original draft validation failures and the later 624 passing script tests with one skip and five installed PostgreSQL header warnings remain separate records. Neither qualifies this experiment.

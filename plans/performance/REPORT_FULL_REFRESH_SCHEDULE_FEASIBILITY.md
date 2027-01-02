# Phase 4 Experiment 1 — frozen-live schedule feasibility

**Outcome: FAIL for the measured frozen-live schedule at 5,000 net inserts/s.** No later experiment may start from this result. The 5M signed-image cap is exhausted before the measured heap build and all five indexes finish; replay, initial lag, final fencing and publication time are not included in that lower bound.

This is an evidence-bound rejection of the measured schedule for the intended insert profile. It does not prove that every conceivable faster build is impossible. No faster schedule has a credible measurement in the retained evidence, so the Experiment 1 gate is not met. The exact unresolved possibility and next decision are recorded below; no budget is relaxed to keep the sequence moving.

## Scope and approved contract

The tested direction is one private logged PostgreSQL heap and a bounded rename, preserving the public name and logical stream ID. The Phase 4 live table is frozen for this gate. The ordinary production limits remain 5,000,000 signed images, 10 progressing rounds, 3 consecutive no-progress rounds, 1,800 seconds and 2 GiB pinned CDC, with a 10,000-row pending threshold and 2.5x disk headroom. No special qualification profile substitutes for these limits.

## Baseline and artifact identity

| Item | Identity |
|---|---|
| Verified target baseline | `origin/main` `f28cef3e04b97fc7bebab8a1a7d5404912882887` |
| Architecture reassessment | `research/full-availability-reassessment` at `f2c51ce5bd1608daa199228536ef4c498054620c`, direct child of `f28cef3e`; architecture report SHA-256 `9ab9542ad185bd14cf7e7aa4f6bc252755580f9524de58dc054830109e3c8eed`; scale report SHA-256 `dfb1e95ea1c2d5b11f82c31b4c97dffcf95575bb5c124448e84275fa13a287bf` |
| Prior Phase 4 research | PR #1711 branch `codex/1561-phase4-availability-harness` head `59ef6e266af9d8a1c6043a964962bbedecf05244`, based on `5035d5fd56fadd3106bfabead74d61ba6bf78b1a`; retained as historical evidence, not this branch's base |
| Prior generation research | PR #1739 branch `experiment/generation-lifecycle-installed` head `ddba928332f949d290ab38d68f8ea416cdc03c33`, based on `0f37393b08dd84185bff759e875e3f8727068cd4`; retained as historical evidence, not this branch's base |
| Attempt A | Source `6655a9bf2f4510ce53b4518eab6ee30fcaa654aa`; PG `18.7 (Debian 18.7-1.pgdg12+2)`; image `sha256:ba010b428744287beaeeb4519ac00466cd8144e66748b4e1c65fa61d1b43a67d`; seed `1561`; 25M rows; 10 CPU / 8 GiB container |
| Attempt A artifact | [`summary.json` at `ac50f0dc`](https://github.com/trickle-labs/pg-trickle/blob/ac50f0dc93c76ce4635d864539267ee99bf64196/benchmarks/full-refresh-availability/results/1612-retry-20261209-a-attempt-1-insert-shadow/summary.json); SHA-256 `4e5fbc61a60cd972eac0ed06a78a2d1398c54aa7cbe07be7a70cba7f53422c88` |
| Attempt B | Source `64ae71a84f2bda0e07f92a00f206e13ded6ca454`; PG `18.7`; image `sha256:7c9a99fb334107c84d93b4d9bf82965a692e82891a95c43d989d9d3478e11e75`; seed `1561`; 25M rows; 10 CPU / 8 GiB container |
| Attempt B artifact | [`attempt summary`](https://github.com/trickle-labs/pg-trickle/blob/ac50f0dc93c76ce4635d864539267ee99bf64196/benchmarks/full-refresh-availability/results/1612-phase35-20261210-attempt-1-summary.md); SHA-256 `ed1f96d05deff8ed2cedb6173f4aa5b866590dfcfab7306f90094d9e6be63b46` |
| Matched analysis | [`qualification-catchup-comparison-1612-20261212.md`](https://github.com/trickle-labs/pg-trickle/blob/ac50f0dc93c76ce4635d864539267ee99bf64196/benchmarks/full-refresh-availability/results/qualification-catchup-comparison-1612-20261212.md); SHA-256 `2534c7defd3f889b201a5ac6225b28ede120bb80008babdb106979cccb3f6eda` |

The historical runs used the non-production 20-round, 7,200-second, 16-GiB pin profile. Attempt B also used a 25M signed-image setting and failed before Phase 3.5; that arm did not test the ordinary 5M publication cap. Attempt A reached Phase 3.5 and failed with 18,090,002 images above its 5M setting. Those runs are historical inputs, not qualification of the current candidate or permission to reuse their expanded profiles.

The current analysis host was macOS Darwin 27.2.0, arm64, Python 3.15.3. Docker 29.10.1 reported a 10-CPU, 16,787,615,744-byte engine. Local `pg_config`/`psql` were PostgreSQL 18.7 and were not used. No database was started or queried and no container was changed for Experiment 1. The published historical attempts ran on macOS 27.2.1 arm64; their captured Docker limits are listed above.

## Reproducible lower bound

For an initially current frozen table and insert-only changes that each add one visible output row:

```text
image_cap = 5,000,000
net_insert_rate = 5,000 rows/second
maximum_time_to_exact_cut = image_cap / net_insert_rate = 1,000 seconds
images_at_cut_lower_bound = net_insert_rate * (bulk_seconds + index_seconds)
```

The archived attempt telemetry gives the following measured wall times before replay:

| Attempt | Bulk (s) | All indexes (s) | Build + indexes (s) | Maximum allowed (s) | Overrun (s) | Insert images by then | Over cap |
|---|---:|---:|---:|---:|---:|---:|---:|
| B | 665.579 | 509.065 | 1,174.644 | 1,000 | 174.644 | 5,873,220 | 873,220 |
| A | 756.047 | 543.638 | 1,299.685 | 1,000 | 299.685 | 6,498,425 | 1,498,425 |

Both are strict lower bounds: the frozen table's starting lag, the final source fence, replay, exact comparison and commit would add work/time. Overlapping replay with index work could change CDC retention pressure and runtime, but it cannot reduce the insert-only multiset difference from a frozen live table after more than 1,000 seconds. With an unchanged 5M cap, any such schedule must finish its exact cut within 1,000 seconds from an initially current frontier.

The same result is consistent with the earlier exact failure: Attempt A's Phase 3.5 comparison found 18,090,002 signed images. Its 8,000 pending-row precheck had not predicted the final image count. A pending count is not a substitute for the exact signed transition.

## Sensitivity

For a source event rate `r` and an illustrative CDC image amplification `a`, image accumulation is `r × a × elapsed_seconds`; the budget time is `5,000,000 / (r × a)`. Insert-only has `a=1`; an update contributes an old and new CDC image (`a=2` for all-update events); deletes contribute one CDC image. Mixed final table diffs may coalesce event history and are not inferred from this simple CDC model. Their exact multiplicity must be measured.

The maximum event rates that fit before the two measured build/index durations, assuming zero initial lag and no replay time, are:

| Measured duration | a=1.0 | a=1.5 | a=2.0 |
|---:|---:|---:|---:|
| 1,174.644 s | 4,256.609 events/s | 2,837.739 events/s | 2,128.305 events/s |
| 1,299.685 s | 3,847.086 events/s | 2,564.724 events/s | 1,923.543 events/s |

The JSON artifact includes the complete matrix for event rates of 1,000, 2,500, 5,000, 7,500 and 10,000 per second and amplifications 1.0, 1.5 and 2.0. Rates below the measured thresholds are arithmetic sensitivity only; adopting a lower workload is a workload change, not a pass against the 5,000/s intended profile.

## Schedule comparison

| Schedule | Assessment under unchanged limits | Outcome |
|---|---|---|
| Build the heap, build all five indexes, then replay to the cut | The insert-only exact transition exceeds 5M before replay starts. | **Mathematically rejected** for 5,000/s on both measured paths. |
| Overlap catch-up with index construction | May reduce pin growth if catch-up service exceeds incoming work. The frozen live table still differs by more than 5M inserts at the measured build completion time. Historical catch-up was also 2,348.928 s and 3,561.842 s, beyond the ordinary 1,800 s ceiling, under special profiles. | **Rejected as a remedy for the frozen-table image cap;** overlap throughput/retention was not measured. |
| Reduce the complete build-to-cut interval below 1,000 s | This is the only unmodified frozen-live path suggested by the arithmetic. No retained candidate achieves it; bulk plus indexes alone took at least 1,174.644 s. | **Unproven; no credible candidate schedule.** |
| Reduce admitted source event rate | At zero initial lag and replay cost, the bound is at most 4,256.609 inserts/s for the shorter trace or 3,847.086 for the longer trace. A real schedule needs lower rates to reserve replay and other work. | **Not an accepted schedule:** it changes the intended workload and has no owner approval. |
| Advance live and candidate independently | Exact residual publication may cancel changes from both generations using the #1845 reconciliation equation. It does not demonstrate candidate CDC retention, per-generation progress or freshness within the unchanged budgets; it also changes the frozen-live Phase 4 gate. | **Phase 6-compatible research question only; cannot pass this gate.** |
| Raise image, pin, round or time limits | Historical expanded profiles are not the ordinary limits. | **Prohibited.** |

## Resource and convergence evidence

The old special-profile runs reached 7,454,187,520 and 9,695,092,736 bytes of pinned CDC, each above the ordinary 2-GiB limit. They applied 18,027,002 images in 2,348.928 seconds and 23,461,002 in 3,561.842 seconds respectively; the first later failed the 5M exact-diff cap and the second did not reach diff staging. Their reported input/service rates and pending probes cannot prove convergence within 10 rounds, 1,800 seconds and 2 GiB. They are retained as negative evidence, not normalized into a pass.

No new runtime resource values are claimed. No measured schedule has demonstrated required source-writer attribution, target-reader waits, freshness, 2.5x headroom or continuous exact reconciliation under the ordinary profile. Undefined freshness values remain proposals for owner approval.

## Decision and stop

Experiment 1 **FAILS** its gate for the measured frozen-live path at 5,000 net inserts/s. The invalidated assumption is that the current private-heap bulk-plus-index schedule can fit the frozen transition inside the ordinary 5M image budget. Experiment 2 and Experiments 3–5 are **BLOCKED** by the approved dependency order; no crash or catch-up work was started.

The smallest evidence that could reopen Experiment 1 is a bounded, source-bound measurement of a concrete same-heap build-to-cut schedule that completes inside the cardinality-derived 1,000-second window and then shows remaining replay, pin and time budget. Any proposed schedule must include all five indexes and exact output cardinality. A schedule requiring independently advancing live state is a separate owner decision because it changes the frozen-live gate. Do not resume experiments on the strength of an unmeasured faster-build hypothesis.

The result is **NO-GO for advancing this frozen-live schedule to physical recovery and catch-up experiments**. It is not authorization to implement or activate Shadow FULL, and it does not prove that a different, measured schedule or separately approved Phase 6 protocol cannot work.

## Reproduction

The complete calculation is in [`phase4-schedule-screen-20261226.json`](../../benchmarks/full-refresh-availability/results/phase4-schedule-screen-20261226.json). It can be checked with:

```sh
python3 -c 'cap=5_000_000; rate=5_000; times={"B":1174.644,"A":1299.685}; assert cap/rate == 1000; assert all(rate*t > cap for t in times.values()); print({name:{"seconds":t,"images":round(rate*t),"over_cap":round(rate*t-cap)} for name,t in times.items()})'
```

The historical inputs are the immutable commits and artifacts in the baseline table above. No database workload is needed to reproduce this arithmetic; it does not replace any later required empirical gate.

# Parallel scheduler ready queue

[Issue #1684](https://github.com/trickle-labs/pg-trickle/issues/1684) asks how much work remains after indexed lookups, and whether removing it warrants a change to dispatch. This investigation is independent of v0.112.0. It changes no release gate, SQL interface, refresh strategy or configuration.

**Keep the current dispatch path.** Over 14 busy ticks with 500 streams, traversal and sorting together accounted for 0.044% of active time. Discovery took a median 254.65 ms per tick, mostly in due checks. Freezing tie order risks fairness, while faster stable sorts save little at the scheduler level. [Reproduce the measurements](../../benchmarks/scheduler-ready-queue/README.md).

## What repeats

[The coordinator](../../src/scheduler/scheduler_loop.rs) holds a stream graph and a separate parallel dispatch state. Committed invalidations advance the shared counter. A missing graph or a pending full rebuild can also force replacement. An incremental update schedules a full rebuild on the next tick, even at the same version. Rebuilding clears the execution graph. In parallel mode a missing or differently versioned graph causes a fresh build and dispatch-state reset, including reconciliation of orphaned in-flight counts. Dry run builds its own graph and logs a traversal before falling through to sequential scheduling.

[ExecutionUnitDag](../../src/dag.rs) assigns IDs starting at one, collapses SCCs, groups diamonds and IMMEDIATE closures, then builds edges and fuses eligible chains. Fusion reuses the head ID and rewires membership and edges. All four maps are private. Construction ends after fusion and there is no public mutator. The graph itself would be the appropriate owner of a saved order. Neither an ID nor the numeric version identifies a unique graph. Production callers of execution-unit topological order are parallel dispatch and the dry-run log. Stream graph validation, condensation and group building are separate work.

[Parallel dispatch](../../src/scheduler/dispatch.rs) checks worker capacity, reaps and polls jobs and processes terminal results. It then runs Kahn traversal. A cycle still warns and aborts dispatch for the tick. It gathers unpaused candidates, sorts and deduplicates member IDs and requests one active eligibility projection for a nonempty batch. Dependency-blocked units are included because an active upstream found idle can release a downstream in this sweep. A reverse pass protects ancestors of running units. The forward pass checks completion, dependencies, pauses, retry backoff, load and due state. Missing or inactive upstreams keep blocking.

The narrow projection from #1681 never authorizes work. Potentially due members and conservative fallbacks use the active point read from #1679 and the full schedule check. A due unit passes a projected and live Shadow check and a durable job lookup before joining the queue. Tier computation takes the most urgent member from the tick projection with a point-read fallback. Both sort and terminal lookup already use the ID index from #1683. No linear lookup was restored. Worker reads, post-lock validation, frontiers and source topology stay live.

The stable sorter prioritizes IMMEDIATE regardless of tier, then atomic and repeatable-read groups and fused chains together, then singletons, cyclic SCCs and finally unknown IDs. Missing tiers default to Hot. The sorter accepts all 256 values even though the tick computes only 0–2. Capacity checks follow sorting. The remaining suffix at the database limit and individual cluster permit failures are deferred. Component reset must account for that set and for in-flight work.

## Decision criteria

Require equivalent ordering and fairness first. For a large-queue optimization look for reproducible savings of at least 20% and 100 µs at 4,000 units, with no material near-capacity loss and a credible contribution to active tick time. Treat a repeated eight-entry slowdown above both 10% and 50 ns as material. For discovery, require an identifiable repeated cost with a safe freshness boundary. A phase below 1% of active time even before optimization offers little justification for a more complex path. These are investigation criteria. The [release policy](../../benchmarks/criterion-qualification/README.md) remains separate.

## Measurement design

Base `cfe3e819cf2bf763aeceaab7667e2c0b0e533916`, test and fixture revision `0d94eb230c20a224aa8ee64a7900c85e46a12ffa`. Runtime Rust is identical. The candidate adds tests under `cfg(test)` and extends the existing [Criterion target](../../benches/scheduler_bench.rs). The first 16-case main pilot gave 334 ns for eight Hot entries on a 4,000-unit graph and 708 µs for 4,000 entries across three tiers (Criterion slopes). The expanded baseline has 92 cases. These initial runs overlapped compilation. Use the paired results below for decisions.

Tests cover 500, 1,000, 2,000 and 4,000 execution units. Full-mode chains and binary trees exercise edges without fusion. Independent roots are either uniform singletons or a repeating sequence of fused pairs, collapsed diamonds, IMMEDIATE closures and singletons. Each mixed graph asserts equal counts. Sort inputs use root ID order to hold kind order constant despite randomized hash tables. Eight, 128 and all units are queued. Tier at position i is `(73*i + 1683) % k` for k of 1, 3 or 256. Queue cloning, graph construction and SPI are outside the timed sort. Rebuild adds one independent member to the source fixture and times execution-graph construction from that graph with a constant mode resolver. It excludes database reads and stream graph construction.

The isolated experiments share one executable with the production reference, identical key logic and a selector outside the timed loop. All variants compare full outputs before timing. Reuse measures the best case of borrowing an already computed vector, with a separate build-plus-first-traversal measurement. It does not scan IDs or implement a live cache. Both sides still need the forward and reverse passes. The original sorter uses stable `sort_by_key`. The alternatives use `sort_by_cached_key`, stable counting placement or `make_contiguous` and the original stable sort. Counting assigns rank zero to IMMEDIATE, 1–768 to the three remaining classes across 256 tiers each and 769 to unknown IDs. It stores one u16 rank per input, converts counts to starting offsets, then writes IDs in input order.

Each comparison uses three adjacent pairs. The repository's `paired_order_seed("1684", variant)` and `paired_order_for_seed` select the order before sampling. The unchanged `compare_paired_estimates` consumes Criterion means. The two displayed times are medians by side. Changes are independent medians of within-pair differences and percentages, so subtracting displayed times need not reproduce them. Every sample is retained. The short local windows, macOS ARM64 host, unpinned CPU, shared executable and concurrent Docker compilation during part of the run make this exploratory evidence. The release protocol requires native Linux AMD64, isolated builds, longer windows and different targets.

## Installed scheduler attribution

One dedicated PostgreSQL 18.7 Testcontainer per series, Linux AMD64 under emulation. The instrumented main build records monotonic times after the latch wake through transaction completion and worker launch. Sleep and asynchronous worker execution are excluded. Only complete paired dispatch and tick records enter the table. Times include unrelated tick work such as frontier collection, maintenance and job polling. Discovery starts after traversal and stops before tier computation. Batch includes SPI and decoding. Due includes the schedule predicate and any full point load. Shadow includes the projected guard and live confirmation. In-flight includes key construction and the job lookup. These four measurements are **inside discovery**. Selection includes the budget check, deferred suffix accounting and any job enqueue. Reset is separate. Medians for individual components need not add up to the median tick.

One shared source, active DIFFERENTIAL streams, 100 ms poll setting, minimum schedule 1 s, load shedding and automatic backoff off, maximum concurrent refreshes one. Starting with one-hour schedules, successively switch prefixes to one second. After warm-up measure 24 waits of 250 ms, inserting one new key per wait for non-idle cases. Actual readiness varies with execution and schedule. A single campaign per series describes costs and is insufficient to compare small time differences across windows.


The 128-stream series used default tiers and a three-second warm-up per step. The 500-stream series cycled the promoted streams through Warm, Cold and Hot and warmed up for nine seconds. “Short” counts one-second schedules. Counts of ready and deferred units include repeat appearances across ticks. CPU is scheduler process time per observed tick, estimated from 10 ms counters across the window. It excludes worker processes.

| Units | Short | Ticks | Median ready | Total ready | Total deferred | Topo µs | Discovery µs | Sort µs | Selection µs | Reset µs | Active ms | CPU ms/tick |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | 0 | 46 | 0 | 0 | 0 | 20.4 | 2437.4 | 0.67 | 0.04 | 8.92 | 28.76 | 27.83 |
| 128 | 8 | 60 | 5 | 297 | 281 | 20.04 | 5644.56 | 2.06 | 1.38 | 11.21 | 30.61 | 29.5 |
| 128 | 64 | 46 | 62 | 2844 | 2832 | 19.48 | 39751.75 | 8.65 | 4.67 | 13.02 | 62.03 | 59.57 |
| 128 | 128 | 45 | 125 | 5642 | 5627 | 19.04 | 71422.96 | 14.12 | 8.67 | 11.62 | 87.8 | 85.33 |
| 500 | 0 | 22 | 0 | 0 | 0 | 43.92 | 3051.67 | 0.46 | 0.19 | 26.52 | 158.52 | 139.55 |
| 500 | 8 | 28 | 6 | 181 | 174 | 45.06 | 6514.5 | 3.69 | 1.23 | 31.81 | 140.42 | 110.71 |
| 500 | 250 | 19 | 249 | 4730 | 4724 | 46.38 | 128804.83 | 73.5 | 13.0 | 36.08 | 266.97 | 235.26 |
| 500 | 500 | 14 | 499 | 6986 | 6982 | 43.98 | 254648.77 | 124.42 | 24.81 | 31.56 | 395.41 | 358.57 |

### Discovery detail

| Units | Short | Batch µs | Due µs | Shadow µs | In-flight µs | Tier µs | Mean ready | Clock pair ns | Sort share % |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | 0 | 2331.83 | 36.12 | 0.0 | 0.0 | 0.62 | 0 | 61.98 | 0.0024 |
| 128 | 8 | 2212.4 | 2602.45 | 344.88 | 378.63 | 2.33 | 4.95 | 61.83 | 0.0067 |
| 128 | 64 | 1618.04 | 29835.4 | 4163.98 | 3949.11 | 27.15 | 61.83 | 62.22 | 0.0139 |
| 128 | 128 | 810.08 | 54897.79 | 7131.54 | 8501.67 | 58.62 | 125.38 | 62.2 | 0.0157 |
| 500 | 0 | 2685.5 | 127.86 | 0.0 | 0.0 | 0.46 | 0 | 60.45 | 0.0003 |
| 500 | 8 | 2326.92 | 3090.19 | 387.0 | 432.71 | 2.35 | 6.46 | 60.39 | 0.0027 |
| 500 | 250 | 2388.75 | 99724.17 | 12321.34 | 13648.17 | 99.5 | 248.95 | 60.21 | 0.0285 |
| 500 | 500 | 2401.12 | 199403.32 | 24736.47 | 27347.27 | 184.46 | 499 | 61.07 | 0.0326 |

The sort share divides total sort time by total active time. Across all eight windows the maximum traversal share was 0.074%. In the 500-short window active ticks ranged from 373.70 to 415.23 ms. Even eliminating traversal and sorting entirely would recover just 0.044% of that window. Instrumentation calibrated 1,000 empty clock pairs per tick. Charging one pair per due check, two per live probe, eight more for phase boundaries and the calibration loop gives about 0.04–0.25% of active time. Logging and SQL statistics overhead were not isolated. Sub-microsecond phases are near timer resolution and sensitive to fixed probe costs.

### Database work

Each entry is calls / cumulative execution ms from pg_stat_statements in the test database. The query fragments used by `tabdb.py` select the eligibility batch, full point reads, live Shadow checks, job checks, recursive frontier query and requested CDC mode query. These observations include other backends and can include nested work. Counter reset and capture bracket slightly different windows from the log records. They exclude planning, SPI setup and Rust decoding. Do not sum them with the clock measurements or treat them as scheduler-only SPI round trips.

| Units | Short | Batch | Full point | Live Shadow | Job | Frontier | Requested CDC |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | 0 | 45 / 80.55 | 0 / 0.00 | 0 / 0.00 | 0 / 0.00 | 45 / 112.78 | 44 / 282.29 |
| 128 | 8 | 58 / 98.63 | 346 / 115.85 | 287 / 2.65 | 287 / 2.59 | 58 / 140.68 | 58 / 335.22 |
| 128 | 64 | 44 / 48.79 | 2767 / 536.70 | 2720 / 43.50 | 2720 / 17.75 | 44 / 80.24 | 44 / 148.25 |
| 128 | 128 | 42 / 12.86 | 5433 / 903.92 | 5377 / 32.99 | 5377 / 74.30 | 43 / 37.00 | 43 / 18.09 |
| 500 | 0 | 21 / 27.49 | 0 / 0.00 | 0 / 0.00 | 0 / 0.00 | 21 / 370.08 | 21 / 648.20 |
| 500 | 8 | 28 / 25.66 | 208 / 57.12 | 181 / 1.15 | 181 / 1.18 | 28 / 78.12 | 28 / 40.55 |
| 500 | 250 | 19 / 18.19 | 4758 / 706.74 | 4730 / 24.14 | 4730 / 22.58 | 19 / 52.36 | 19 / 27.43 |
| 500 | 500 | 14 / 14.09 | 6983 / 1021.95 | 6963 / 35.52 | 6963 / 33.82 | 14 / 43.56 | 14 / 20.86 |

With 499 ready, median due evaluation took 199.40 ms, or about 78% of discovery. Live Shadow and job checks together took another 52.08 ms. The narrow batch took 2.40 ms. Only four of 6,986 ready appearances escaped capacity deferral. Full point reads and both live checks scale with potentially dispatchable members even when the budget is largely exhausted. Idle behavior differs sharply. The 500-stream idle window had zero full point reads and zero live checks, and the large cost lay outside the ready path. The idle frontier and requested CDC queries alone recorded 370 and 648 ms respectively over that window.

Skipping due checks could incorrectly unblock a child or misclassify deferred work. Delaying the live checks until after sorting can admit unavailable units into the deferred set. The eligibility batch cannot substitute for full scheduling state or for confirmations after concurrent changes. Neither early truncation nor caching these results across ticks has a demonstrated equivalence guarantee. A separate follow-up should profile full-load SPI planning, decoding and schedule evaluation independently under sustained saturation, and test whether a single-snapshot batch can preserve these live confirmations. This would require explicit concurrency and recovery analysis alongside #1674. No changes to metadata ownership or freshness were made.

## Paired results

The baseline in each row is that experiment's own production reference. All-ready rows below use three tiers and independent singleton units unless marked otherwise. See [raw evidence and reproduction](../../benchmarks/scheduler-ready-queue/README.md) for all 144 comparisons, including all pair estimates and the full-domain stress cases.

| Isolated path | Baseline | Experiment | Paired change | Paired % | Interpretation |
|---|---:|---:|---:|---:|---|
| Traverse 4,000 independent units | 207.48 µs | < 1 ns | −207.48 µs | > 99.9% saved | Borrow only, freezes ties |
| Traverse 4,000 in chain | 417.77 µs | < 1 ns | −417.77 µs | > 99.9% saved | Borrow only |
| Traverse 4,000 branching | 358.44 µs | < 1 ns | −358.44 µs | > 99.9% saved | Borrow only |
| Rebuild 4,000 → 4,001 | 34.552 ms | 34.789 ms | +0.198 ms | +0.57% | First traversal moved to build |
| Cached keys, 8 Hot | 322.96 ns | 238.08 ns | −85.00 ns | −26.28% | Faster |
| Cached keys, 8 mixed tiers | 784.70 ns | 252.58 ns | −533.10 ns | −67.69% | Faster |
| Cached keys, 128 | 24.90 µs | 3.86 µs | −21.04 µs | −84.44% | Faster |
| Cached keys, 500 | 99.36 µs | 15.73 µs | −83.30 µs | −83.83% | Faster |
| Cached keys, 1,000 | 198.72 µs | 33.87 µs | −164.85 µs | −82.99% | Faster |
| Cached keys, 2,000 | 335.05 µs | 70.32 µs | −264.73 µs | −79.01% | Faster |
| Cached keys, 4,000 | 678.75 µs | 143.43 µs | −531.55 µs | −78.31% | Faster |
| Cached keys, 4,000 Hot | 176.65 µs | 96.91 µs | −79.79 µs | −45.17% | Smaller absolute gain |
| Cached keys, 4,000 mixed kinds | 789.32 µs | 136.98 µs | −652.33 µs | −82.55% | Faster |
| Cached keys, 4,000 with 256 tiers | 2,297.10 µs | 182.15 µs | −2,114.95 µs | −92.23% | Stress only |
| Buckets, 8 Hot | 324.62 ns | 524.40 ns | +197.48 ns | +60.41% | Small-queue regression |
| Buckets, 4,000 | 646.42 µs | 89.72 µs | −556.63 µs | −86.11% | Fastest three-tier case |
| Contiguous deque, 8 Hot | 313.55 ns | 302.24 ns | −11.38 ns | −3.63% | Small |
| Contiguous deque, 4,000 Hot | 173.09 µs | 170.79 µs | −2.29 µs | −1.33% | Inconclusive |
| Contiguous deque, 4,000 | 653.55 µs | 419.34 µs | −228.08 µs | −34.94% | Faster |

The additional combined trial used `make_contiguous().sort_by_cached_key(...)` on the original deque, preserving the key definition and stable ties.

| Combined sorter | Baseline | Experiment | Paired change | Paired % |
|---|---:|---:|---:|---:|
| 8 Hot on 4,000 | 343.44 ns | 235.86 ns | −106.67 ns | −30.93% |
| 500 | 99.88 µs | 17.09 µs | −82.95 µs | −83.15% |
| 1,000 | 203.90 µs | 36.15 µs | −162.49 µs | −81.80% |
| 2,000 | 347.73 µs | 72.69 µs | −275.03 µs | −79.09% |
| 4,000 | 699.58 µs | 154.32 µs | −544.47 µs | −77.82% |
| 4,000 mixed kinds | 835.79 µs | 141.13 µs | −695.39 µs | −83.20% |

All 72 combined medians improved. The three 4,000-entry three-tier changes were −77.8%, −77.8% and −77.9%. One 1,000-entry Hot pair regressed by 21.5% after two improvements of 45.8% and 44.3%. The comparison warning stands. This run overlapped Testcontainers activity.

The cached-key comparison improved all three pairs in each of 24 cases. At 4,000 and three tiers, the individual changes were −78.3%, −79.1% and −78.0%. Baseline means ranged from 648 to 688 µs. The eight-Hot bucket losses were 59.7%, 68.2% and 60.4%. The median absolute loss falls below the release gate's 250 ns floor but fails the small-queue criterion here.

### Why the graph stays uncached

A fresh randomly seeded in-degree hash map determines the initial ready roots. Across six runs of 64 traversals on an unchanged graph with 4,000 independent units, the numbers of distinct first IDs were 64, 63, 64, 64, 63 and 64. A saved order would produce one. Stable sorting then preserves the changed tie order. Under saturation, earlier independent components can reset and become due again while the same suffix remains deferred. This is a fairness risk, even though either order satisfies the graph edges. The observation establishes variation, without promising random fairness or proving starvation in production.

Caching would retain at least 32,000 bytes of IDs at 4,000 units plus vector capacity and header. A graph-owned vector would be dropped on replacement, with no separate invalidation scan. A borrowed slice eliminates almost all traversal construction cost but still requires both scans. The build penalty varied from +0.5% to +3.1% in the three 4,001-unit pairs. A new tie rotation policy would itself change scheduling semantics. No cache was added.

### Allocation and complexity

A separate build wrapped the Rust system allocator. Counts and total requested bytes below cover one sort call on a cloned contiguous deque, excluding creation of the input, maps and graph. These are allocation requests including any output storage, not RSS or live peaks. They agreed across tier distributions and graph kinds. No allocator probes ran in timed Criterion trials.

| Implementation | 8 entries | 128 entries | 4,000 entries | Cost and locality |
|---|---:|---:|---:|---|
| Production | 1 / 64 B | 1 / 1,024 B | 2 / 64,000 B | Stable O(R log R) worst case, repeated map probes |
| Cached keys | 2 / 128 B | 2 / 2,048 B | 2 / 64,000 B | O(R log R), one key per entry plus index and rearrangement |
| Buckets | 2 / 80 B | 2 / 1,280 B | 2 / 40,000 B | O(R + 770), u16 ranks and output plus 6,160 B of stack offsets |
| Contiguous deque | 0 / 0 B | 0 / 0 B | 1 / 32,000 B | Same stable algorithm, may move a wrapped input |

The counting pass avoids repeated hash probes but scatters writes across output ranges. Cached keys sort compact key/index records. Hardware cache misses were not measured. The allocator results depend on the compiler and standard library.

The combined experiment uses the same O(R log R) cached-key operation and reuses the input deque. It avoids the separate collection step but still needs temporary key storage. Allocation counts for that combination were not measured.

## Decision for #1684

Retain the existing implementation. The cached-key variants clearly clear the isolated large-queue hurdle, and the combined variant would be the first choice if sorting became material. The installed results fail the active-time criterion by a wide margin even for perfect elimination. A 4,000-stream installed workload was not measured. Extrapolating a 4,000-entry Rust speedup to dispatch latency would mix machines, builds and workloads. Counting also penalizes small queues, and using a contiguous slice alone has uneven benefits. No extra runtime allocations or cache lifetime rules were introduced.

There is no distinct integrated runtime candidate. Discovery, SPI, CPU, rebuild and complete tick deltas for a shipped change are therefore unmeasured. The rebuild comparison above includes the hypothetical first traversal only. All probes and alternative sorters were removed. Future work can rerun the maintained production benchmarks if the balance changes after metadata improvements.

## Correctness and scope

The mixed-kind fixture queues Cold IMMEDIATE ID 1 before Hot IMMEDIATE ID 0. Forcing the production tier branch for IMMEDIATE in a disposable negative control reversed those two outputs and failed the targeted test. The expected output and queue stayed fixed. The original branch was restored before building any measured variant.

The differential test uses ChaCha seed `[84; 32]`, nine lengths from zero to 4,096 and eight permutations/distributions per length. It compares every ID against an independent stable key reference including arbitrary u8 tiers, missing priorities, absent IDs, ties, both consistency group kinds, fused chains, cyclic units and IMMEDIATE. Temporary wrappers checked all four alternatives against the original sorter in all seven priority tests, including those 72 cases. The fixture matrix checks the alternative orders before timing.

The replacement test exercises an empty graph, singleton, added and removed members, the same IDs with the dependency reversed, replacement at the same version, changed grouped and fused membership and a cycle. Repeated traversals are compared exactly only when the order is unique. Existing tests cover fusion contraction and external edges, diamond in-flight protection, permanent failure, per-component reset and capacity deferral. No test assumes a deterministic order among independent roots.


### Local verification at the fixture revision

- `just fmt`, `just lint` including agent metadata, and `git diff --check` passed. Clippy reported no Rust warnings. The pgrx build replayed five unused-parameter warnings from Homebrew PostgreSQL headers.
- `just test-unit` passed 2,862 tests including 162 scheduler and 106 DAG tests, zero ignored. `just test-integration` passed 155, zero skipped. `python3 -m unittest discover -s scripts -p 'test_*.py'` ran 652, one skipped.
- `scripts/run_unit_tests.sh pg18 test_sort_priority_mixed_kinds_stable_and_missing_ids` failed once as designed under mutation. `scripts/run_unit_tests.sh pg18 test_sort_priority` passed seven tests in each of the two disposable differential builds.
- `DOCKER_PLATFORM=linux/amd64 just build-e2e-image` built the uninstrumented fixture revision in a separate source export with a dedicated image tag. The source tree matched the commit. Image ID `sha256:e8b5fad6e61549ffcccad6b44491dcb5dc63d1b5466ce876a31550d4d5aad4bb`, library SHA-256 `36ed63c9fc93b215ac6e8270a6110d28321aca6ba516ccd62f2f59dcc05c7497`, PostgreSQL 18.7.
- The command below passed 136 tests with zero skipped and zero retries, including shared harness checks, mixed scheduling, diamonds, retryable and permanent failures, eligibility changes, IMMEDIATE, five fused-chain scenarios, quotas, tier changes and a partitioned writer. The two separate instrumented workload invocations each ran one test and filtered out three shared tests.

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:rq1684-0d94eb2 scripts/run_e2e_tests.sh \
  --test e2e_bgworker_tests \
  --test e2e_quota_tests \
  --test e2e_mixed_scheduling_tests \
  --test e2e_error_state_tests \
  --test e2e_scheduler_tests \
  --test e2e_dag_autorefresh_tests \
  --test e2e_dag_immediate_tests \
  --test e2e_tier_scheduler_tests \
  --test-threads 3 --retries 0 --no-fail-fast
```

### First attempts and limits

Disposable exports initially lacked build inputs excluded from Git archives, including the lockfile and test files. Restoring the tracked inputs and selecting Linux AMD64 corrected the builds. An incompatible architecture build was discarded before test execution. The suite inventory initially rejected the temporary profiling target. It passed after removal of the disposable target, with no change to CI allocation. The evidence archive preserves these failures and the ordering mutation.

`python3 scripts/ci_pr_suite.py --list`, `just check-docs-drift` and `python3 scripts/gen_plans_index.py --check` passed. Two additional diagnostics matched the base byte for byte. `python3 scripts/check_docs_truth.py` exited 1 on four existing procedure references and two library filenames classified as GUCs. `python3 check_links.py` returned success but reported 45 existing broken links. None concern this report.

These checks are local. The PR tracks hosted validation and integrated queue checks. No runtime path, SQL contract, configuration, native partition or TimescaleDB implementation changed. DVM, dedicated TimescaleDB and release certification were outside this test and benchmark change. Shadow FULL stayed off and #1519 remains suspended. There is no user-facing release change or v0.112.0 dependency.

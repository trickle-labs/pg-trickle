# #1612 insert-shadow attempt diagnosis

Date: 2026-12-09
Candidate: `6655a9bf2f4510ce53b4518eab6ee30fcaa654aa`
Attempt: `1612-retry-20261209-a-attempt-1`, build `1`, 25,000,000-row insert arm

## Result

The build failed before cutover with `SHADOW_DIFF_TOO_LARGE`: Phase 3.5 counted 18,090,002 signed row images, above the unchanged `pg_trickle.shadow_max_diff_rows` limit of 5,000,000. The old live relation was retained. This was neither catch-up non-convergence nor a timeout.

The catch-up itself converged in attempt round 20: 13 `progressed`, 6 `held_back`, and 1 `converged` event. It applied 18,027,002 delta rows from an 18,026,960-row input estimate. The final pending probe was 8,000 rows, below the 10,000 cutover threshold. The frontier advanced from `A/42514E88` to `1B/B616B5B7`. The maximum worker-reported pin usage was 7,454,187,520 bytes, below the exact 17,179,869,184-byte limit. The worker had 3,551 seconds left in its 7,200-second duration budget at convergence.

## Measured bottleneck

The failure occurred in Phase 3.5 while staging the signed difference for the deferred `gold_1.umsatz_kunde_monat` downstream. The failure record is in `run-1-insert-shadow/shadow-builds.json` and the complete run summary. `diff_stage_ms` remains null because the phase aborts before it commits its completion metrics.

The build-state samples place `STAGING_DIFF` from 15:29:57.176 UTC through failure at 16:25:49.716 UTC (about 55 minutes 52 seconds). The captured `auto_explain` plan reports 3,321,970 ms for the full diff query. That query assigns `row_number()` over both the live and shadow relations, partitions by `__pgt_row_id`, and joins the row images; its captured plan lists no indexes, and the phase parser found zero row-id-index plan markers. Direct `pg_ls_tmpdir()` samples reached 46,716,230,864 bytes. The `pg_stat_database` temp-byte delta was zero, so the direct temp-directory high-water is the useful spill measurement here.

Catch-up made meaningful progress: estimated incoming CDC was about 4,935 rows/second at the median across sampled progress rounds, while the median effective catch-up input rate was about 7,711 rows/second (1.56x). The capped pending-row probe stayed above 10,001 through round 18 and reported 8,000 at round 20, so intermediate exact backlog sizes are unavailable. Applied delta cardinality is recorded independently in `round-metrics.json`.

## Availability and correctness

Workload coverage passed: source writers, silver and gold readers, and unrelated stream refreshes ran, with no workload SQL errors. The availability gate failed because source-writer lock logging recorded waits, up to 88.294 ms, on an `ExclusiveLock` for extension of source relation `17913` (`erp_sales_a`). The lock sampler did not sample those waits; its median interval was 68.573 ms. Silver-reader lock-wait and unrelated-stream progress checks passed.

The exact frontier-aligned correctness oracle and downstream differential-cycle checks were skipped because no cutover occurred. This attempt therefore passed neither the full correctness criteria nor the availability criteria.

## Resource and lifecycle notes

The exact pin limit was effective and the 16 GiB pin watchdog did not fire. The largest per-round pin value was 7.454 GB. PostgreSQL direct temp-directory usage peaked at 46.7 GB; WAL generated during the measured refresh interval was 45.0 GB. Host disk free space reached a minimum of 125,627,498,496 bytes against the 31,625,000,000-byte reserve. The configured container limits remained 10 CPUs, 8 GiB memory, and 2 GiB shared memory. Docker reported 8,319,438,848 total bytes, so the explicitly authorized one-time memory-gate override was used; observed container use stayed around 3 GiB and no OOM occurred.

After the database run had recorded `SHADOW_DIFF_TOO_LARGE`, `run.py` began compressing artifacts. The coordinator disk watchdog only reads the uncompressed `host-disk-samples.jsonl`; compression had moved it to `.jsonl.gz`, so the coordinator reported a missing sample and sent SIGINT during compression. This explains the runner exit code 1 and does not change the database failure reason. The summary and budget records are present, every `.gz` artifact passed integrity validation after recovery, and the interrupted `reader_gold.82300.gz.partial` was retained alongside its intact raw source and a round-trip-verified replacement gzip.

## Source references

- `src/refresh/shadow_cutover.rs`: Phase 3.5 row-image diff construction and the fail-closed row-count check.
- `src/config/scheduler.rs` and `docs/GUC_CATALOG.md`: unchanged 5,000,000-row default for `pg_trickle.shadow_max_diff_rows`.
- `benchmarks/full-refresh-availability/run.py`: `compress_raw_artifacts()` moves raw samples to `.gz` after compression.
- `benchmarks/full-refresh-availability/qualify-25m-1612.py`: disk watchdog currently expects the uncompressed sample path.

No other qualification arm ran. This result does not qualify #1612 or #1561.

## Additive catch-up telemetry correction (2026-12-12)

The historical sentence above reporting an approximately 7,711-row/s median
effective catch-up input rate is not reproducible from the retained
`round-metrics.json`. Recalculation gives a median of 7,584.1 rows/s and a
weighted progressing-round rate of 7,675.6 rows/s for
`cdc_input_rows_estimate / round_ms`. The old harness field
`applied_rows_per_second` divided by `shadow_apply_ms`, so it measured SQL
shadow-apply time, not end-to-end catch-up. This correction is additive; the
historical text and run artifacts remain unchanged. See the
[two-attempt comparison](qualification-catchup-comparison-1612-20261212.md)
for exact denominators and the later attempt's corrected rates.

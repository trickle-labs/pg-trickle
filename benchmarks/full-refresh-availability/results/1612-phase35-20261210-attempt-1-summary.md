# #1612: single authorized insert-shadow attempt

**Result: FAIL; qualification remains INCOMPLETE.** This report records exactly one authorized 25M-row insert-only Shadow FULL attempt. No other arm or retry was started.

## Candidate and enforced profile

- Source commit: `64ae71a84f2bda0e07f92a00f206e13ded6ca454`.
- Immutable image: `sha256:7c9a99fb334107c84d93b4d9bf82965a692e82891a95c43d989d9d3478e11e75`; PostgreSQL `18.7`.
- Attempt ID: `1612-phase35-20261209-retry01-attempt-1`; 25,000,000 rows; seed `1561`.
- Requested mode: `shadow_required`; worker verification passed for 20 progressing rounds, 25,000,000 aggregate signed images, exactly 17,179,869,184 retained CDC bytes, and 7,200 seconds. The no-progress limit was 3 rounds and the pending-row convergence threshold was 10,000.
- Production defaults remained `locked`, 10 catch-up rounds, and 5,000,000 signed images.
- Disk controls remained 500,000,000,000 bytes initial free space, 100,000,000,000 bytes cancellation buffer, 131,625,000,000 bytes soft-stop free space, and 31,625,000,000 bytes protected reserve. The initial gate passed. No memory override was used.
- Docker caps remained 10 CPUs, 8,589,934,592 container-memory bytes, and 2,147,483,648 shared-memory bytes. Docker reported 16,787,615,744 total memory bytes.

## Failure and catch-up evidence

The shadow build failed closed with `SHADOW_CATCHUP_NONCONVERGENT`: it consumed all 20 progressing rounds without reaching the 10,000-row convergence threshold. The bounded pending probe was saturated at 10,001 on every progressing round; held-back rounds did not sample pending rows. The exact backlog therefore remains unknown but exceeded the threshold.

The build ran for 4,736,486 ms (1 h 18 min 56.486 s), with 2,463,514 ms remaining under the time limit. Bulk build took 665,579 ms; index build took 509,065 ms. There were 27 catch-up events: 20 progressed and 7 were held back. The worker applied 23,461,002 delta rows from an estimated 23,461,382 CDC input rows. Median applied rate was 19,100.8 rows/s; median estimated incoming rate was 4,950.7 rows/s. The worker-reported CDC pin peak was 9,695,092,736 bytes, leaving 7,484,776,448 bytes under the exact 16 GiB limit.

| Event | Progress round | Outcome | Applied rows | Duration (ms) | Pending probe | CDC pin (bytes) |
|---:|---:|---|---:|---:|---:|---:|
| 1 | 1 | progressed | 5739002 | 791974 | 10001 | 3995951104 |
| 2 | 1 | held_back | 0 | 50 | not sampled | 3995951104 |
| 3 | 2 | progressed | 3907000 | 574353 | 10001 | 5194874880 |
| 4 | 3 | progressed | 2914000 | 445929 | 10001 | 6107013120 |
| 5 | 4 | progressed | 2218000 | 348493 | 10001 | 6821044224 |
| 6 | 5 | progressed | 1735000 | 304679 | 10001 | 7434469376 |
| 7 | 6 | progressed | 1491000 | 241176 | 10001 | 7918469120 |
| 8 | 7 | progressed | 1176000 | 193187 | 10001 | 8308064256 |
| 9 | 8 | progressed | 945000 | 155395 | 10001 | 8635760640 |
| 10 | 9 | progressed | 797000 | 132012 | 10001 | 8914771968 |
| 11 | 10 | progressed | 679000 | 102655 | 10001 | 9126707200 |
| 12 | 10 | held_back | 0 | 62 | not sampled | 9126707200 |
| 13 | 10 | held_back | 0 | 21 | not sampled | 9126707200 |
| 14 | 11 | progressed | 514000 | 81583 | 10001 | 9289252864 |
| 15 | 11 | held_back | 0 | 21 | not sampled | 9289252864 |
| 16 | 11 | held_back | 0 | 16 | not sampled | 9289252864 |
| 17 | 12 | progressed | 395000 | 56413 | 10001 | 9398067200 |
| 18 | 13 | progressed | 0 | 41 | 10001 | 9398362112 |
| 19 | 14 | progressed | 264000 | 34805 | 10001 | 9484591104 |
| 20 | 15 | progressed | 209000 | 29443 | 10001 | 9545850880 |
| 21 | 16 | progressed | 148000 | 21005 | 10001 | 9599959040 |
| 22 | 16 | held_back | 0 | 18 | not sampled | 9600204800 |
| 23 | 17 | progressed | 132000 | 18191 | 10001 | 9634545664 |
| 24 | 18 | progressed | 83000 | 11688 | 10001 | 9663479808 |
| 25 | 18 | held_back | 0 | 25 | not sampled | 9663881216 |
| 26 | 19 | progressed | 72000 | 10340 | 10001 | 9681756160 |
| 27 | 20 | progressed | 43000 | 6988 | 10001 | 9695092736 |

## Resource use and comparison

- Host free space was 561,943,195,648 bytes before setup. Minimum sampled free space was 488,933,355,520 bytes; peak growth from the first host sample was 72,946,053,120 bytes. The 131.625 GB soft-stop did not trigger. After cleanup, a host check reported 556,761,063,424 bytes free.
- Docker VM root free space before the run was 912,993,509,376 bytes. The run's periodic disk telemetry sampled the host PostgreSQL data mount; it did not record a time series for Docker VM root free space, so a Docker VM peak is not claimed. Operator spot checks observed at most 2.722 GiB container memory; these were not a continuous memory trace.
- Cumulative WAL generated during resource sampling was 54,899,023,705 bytes. Peak retained `pg_wal` files were 4,311,744,512 bytes. These are different measurements; `max_wal_size=4 GiB` is not a hard cap. Verified settings: logical WAL, `wal_keep_size=0`, `max_slot_wal_keep_size=-1` with zero slots present, archiving off, `min_wal_size=83,886,080` bytes, and checkpoints every 300 seconds with completion target 0.9.
- The sampled temporary-directory peak was 7,553,234,742 bytes. The sampled `pg_stat_database` counters peaked at 4,371,772,288 temp bytes and 25 temp files, with zero counter increase during the sampling interval. Database bytes peaked at 62,682,789,567; database plus retained WAL peaked at 66,977,756,863.
- The previous failed attempt completed Phase 3.5 in 3,321,970 ms and produced 18,090,002 signed images; its reported temp-directory peak was about 46.7 GB and host disk growth about 122.4 GB. This attempt failed before Phase 3.5, so its signed-diff cardinality, Phase 3.5 duration, and narrow matching selection are **not measured**. It is not valid to infer that this attempt satisfied the 25M signed-image cap.

## Availability, correctness, and cleanup

- Availability status: **INCONCLUSIVE** under the approved refresh-attribution policy. No sampled or logged source-writer wait was classified as refresh-strategy-attributable, and no shadow-induced candidate wait was established. There were 53 sampled writer-to-writer wait intervals and 132 sampled relation-extension intervals with attribution unresolved. PostgreSQL logs retained three completed writer-to-writer relation-extension waits: 58.688 ms in BUILDING, and 60.160 ms and 78.600 ms in CATCHING_UP. Ordinary writer contention remains separately reported; uncertain attribution is not treated as zero.
- Workload coverage passed with 23,443 source-writer transactions, 11,434 silver-reader transactions, 3,735,169 gold-reader transactions, and 1,226 unrelated-stream refreshes. No workload SQL errors were recorded.
- The seven-case frontier-oracle preflight passed before the run. The exact post-cutover frontier oracle and all five downstream differential cycles were skipped because catch-up did not converge and cutover did not occur. Phase 3.5, publication, and retired-storage processing were not reached. No signed-image multiset equivalence result is available.
- The coordinator stopped after the one insert-shadow arm; the three other arms were deferred. It recorded zero cleanup errors and zero watchdog errors. The run-owned container and host data directory were removed. No staged diff or retired relation was created.

Raw attempt artifacts remain in the private local evidence bundle and are not included in this summary. A local SHA-256 manifest verified 52 evidence files (53,284,325 bytes); all 22 compressed files passed gzip integrity checks. The manifest is retained outside the repository.

The attempt does not qualify #1612 or #1561. Any further full-scale attempt requires separate authorization.

## Additive evidence correction (2026-12-12)

The reported median `applied rate` of 19,100.8 rows/s is the median of
`applied_delta_rows / shadow_apply_ms`; it measures SQL shadow-apply time only.
It is not end-to-end catch-up throughput. The retained round data gives a
progressing-round wall applied rate of 6,589.5 rows/s and a catch-up elapsed
rate of 6,586.8 rows/s. The latter denominator is the recorded build elapsed
less bulk and index build time because the attempt stopped before Phase 3.5.
The exact formulas and per-round comparison are in the
[catch-up comparison](qualification-catchup-comparison-1612-20261212.md).

The earlier sentence saying no Docker VM root time series was recorded was
incorrect. The private coordinator evidence has 565 usable Docker VM-root
samples; the minimum free-space reading was 912,960,557,056 bytes. The
coordinator watchdog ran and recorded no errors or disk-stop trigger. It
samples `df` on the labeled container root and is not a direct measurement of
the Docker Desktop virtual-disk file. The full boundary and counts are in the
linked comparison document. The original paragraph is preserved as historical
report text; this section is the correction.

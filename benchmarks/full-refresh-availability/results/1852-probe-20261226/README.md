# Verifier preflight and the index-order admission decision

**Stopped before the first comparison.** The owner approved A and conditional B under the [isolated diagnostic decision](https://github.com/trickle-labs/pg-trickle/issues/1852) and [research report](../../../../plans/performance/REPORT_FULL_REFRESH_ROW_PROBE.md) at 86fc7332a078aa11f2a36214edb5743f6fabf6b6. This is local evidence only. Three of seven arms ran once each. Zero Stage B arms, retries, integrated treatments, replay, publication or qualification runs. No unused allowance carries over.

## What changed the decision

The exact comparator worked on both mixed fixtures. Its measured throughput misses the admission test even allowing zero lookup time. From the [previous control](../1851-construction-20261226/analysis.json), charge 208.389 s before construction and 158.765 s for construction less 4.371 + 4.979 + 4.739 s for the three omitted indexes. That leaves **211.935 s** of 565 s work per arm, keeping 35 s teardown separate. Each comparison reads two sides. For each object take the larger measured mean framed bytes per row and the slower combined bytes/s across A1 and A2. Estimate seconds as 2 × rows × width / rate, with sorting and reread in the measured time.

| Sequential check | Rows per side | Bytes/row | MB/s | Forecast s | Estimated 64 MiB runs/side |
|---|---:|---:|---:|---:|---:|
| Candidate at previous actual cut | 3,551,000 | 766.60 | 37.01 | 147.12 | 41 |
| Frozen silver | 3,500,000 | 766.94 | 36.81 | 145.85 | 40 |
| Frozen gold at observed 92% | 3,220,000 | 117.95 | 20.60 | 36.87 | 6 |

Snapshot plus silver alone costs 292.97 s. With gold the estimate is **329.84 s**, requiring at least 1.56× overall verification throughput before any lookup, final checks or additional overhead. Estimated peak run payload with scratch reuse is 5.07 GiB. Larger fan-in, row mix, storage and cache can change both rates and peaks. The merge scans run heads linearly. Only three runs per side were exercised on ordinary preflight rows. These are admission estimates, neither lower bounds nor evidence of large-scale resource compliance.

No measurement of K first, P second, cost transfer, paired lookup slowdown or replay exists here. Neither schedule model gains new large-build evidence. No reversal or architectural verdict follows from this time stop. A conservative forecast that fits every required check and fresh approval would be necessary before spending further. Experiment 1 remains FAIL, 2–5 BLOCKED. Keep locked FULL, Shadow containment, deferred Phase 6 and independent recovery proof. The historical 8 GiB + 4,096 B failure stands.

## Observed results

| Arm | Snapshot rows | Construction s | New / legacy snapshot s | Cgroup peak B | Peak recorded merge scratch B | Arm incl cleanup s |
|---|---:|---:|---:|---:|---:|---:|
| A1 mixed 20K | 70,949 | 5.795 | 2.716 / 2.577 | 663158784 | 108781410 | 40.41 |
| A2 mixed 200K | 250,949 | 10.492 | 10.391 / 9.610 | 1689141248 | 384529088 | 87.68 |
| A3 interrupt 20K | 70,949 built | 5.505 | intentionally stopped | 519069696 | 24448 | 27.26 |

Seed 1662, serial load and original sc0, FULL, sc1–4, ANALYZE. Six readers, two writers and unrelated progress. Timed demand 5,004 and 5,052 mutations/s. Both completed arms matched the independent snapshot reconstruction and bidirectional binary EXCEPT ALL with zero missing or extra occurrences. New first on A1, legacy first on A2. Frozen silver and gold, live metadata, CDC transaction counts, repeated edits, preimages and all five forced access paths against scans passed. A3 is exclusively a fault test.

Ten side cases per completed arm agreed on directional counts and unmatched bytes, including duplicates, NULLs, wide final bytes, binary, numeric scale and branch changes. Forced equal probes produced four matches versus two exact identities. File tests rejected truncation, oversize, malformed framing, simulated short write and run exhaustion. File merge interruption returned 143. In A3 SIGTERM after the first spill failed COPY with exit 143. Scratch was removed and rollback plus SELECT 1 succeeded within 3 ms of the logged error. Cleanup finished within one second of that error. Startup readiness noise and expected COPY error remain in the logs. No surviving diagnostic containers, scratch or database volume. After matching copies twice, stale VM handles required forced detach of only the private quota image.

## Bounds and limitations

Linux peak plus 512 MiB outside reserve reached 2,226,012,160 B against 6 GiB acceptance. Host controller and child high-water samples reached 81,199,104 B. The 8 GiB hard ceiling stayed unchanged. No swap, tighter 6656 MiB group cap, early stop at 5632 MiB, no memory events, longest watcher interval 72.51 ms. Recorded merge RSS peaked at 70,512 KiB with 256 MiB address-space cap. Fixed arena, bounded descriptors and at most 64 runs per side. Runs limited to 3 GiB per side, serial oracle temp limited to 1023 MiB within 7 GiB. Largest sampled top-level PG temp 389,545,422 B. Private 18 GiB APFS image and host/VM reserve checks applied. Host RSS, SQL waits and temp are sampled. Per-probe first-side RSS and nested transient file peaks are not independently established. Lifetime group peak includes the legacy check. No claim of independent review or full qualification.

## Offline reproduction

Use a fresh empty directory for extraction. No database is needed. Check MANIFEST.sha256 in this directory with shasum -a 256 -c MANIFEST.sha256. Extract raw.tar.gz, then from the extraction root run python3 reduce.py and compare stdout byte-for-byte with analysis.json. PIN contains the original harness, generator, image file and build hashes. Executables are excluded. Each attempt checked shasum -a 256 -c PIN then ran TESTCONTAINERS_RYUK_DISABLED=true with the local Docker socket and the prepared Python environment using python -u diagnostic.py N for N = 1, 2, 3. The native helpers were built with linux/arm64 gcc -Wall -Werror -static -O2 in pg_trickle_builder:pg18 after emulated startup under the address cap failed in preparation. PostgreSQL 18.7 and extension 0.111.0 used the pinned amd64 image in iid. No database attempt was replaced.

Each arm contains UTC and elapsed events, plans, statements, settings, ledger, host and database samples, file inventory, server and reader logs. Merge values list left/right counts, missing/extra, left/right framed bytes, left/right runs and second process peak KiB. Watch columns are monotonic seconds, interval, current and peak bytes, dirty, writeback, file, anon, max and OOM events, VM free, summed RSS KiB and CPU microseconds. Use watch.peak for the lifetime maximum. Preparation started 10:38:25 UTC on 2026-12-26, A1 started 10:47:07, A3 ended 10:50:22 and volume cleanup finished 10:50:52. See the manifest timestamp for evidence closeout.

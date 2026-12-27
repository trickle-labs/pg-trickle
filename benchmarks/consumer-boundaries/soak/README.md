# Refresh backend memory

The additional reliability run started on 2026-12-27 at 00:36:27 UTC.
Its deadline was 08:36:27 UTC. The starting revision was
`8b5f9879d2999418b89fcd7e99e73b750e8d81de`. The extension, workload sizes,
15 warm-up rounds and final RSS limit stayed the same. Both the baseline
and the revised harness exceeded the strict 20% limit at 10 and 60 minutes.

## Stability test

Use a Linux Docker engine with the [build prerequisites](../../../INSTALL.md).
Run from the repository root with matching build and runtime architectures.

```sh
just build-e2e-image
scripts/run_e2e_tests.sh --test e2e_soak_tests --retries 0 --no-capture --no-fail-fast
SOAK_DURATION_SECS=600 scripts/run_e2e_tests.sh --test e2e_soak_tests --run-ignored all --no-capture --retries 0 --no-fail-fast --test-threads 1 -E 'test(=test_soak_stability)'
```

Use 30 seconds for the PR checkpoint and 3600 for the one-hour test.
The soak uses PostgreSQL random values and concurrent scheduling. Replay
reproduces the workload, with different row samples and timing. The table
reports single observations on a shared arm64 Mac with 10 CPUs, 32 GiB RAM
and Docker Desktop with 10 CPUs and 15.6 GiB. The E2E image was built using
`tests/Dockerfile.e2e`, PostgreSQL 18.7, pg_trickle 0.111.0 and pgrx 0.18.0.
Its digest was `sha256:4045aa1c3bc26607bb458474a442c3eb7de94f25c4586a8d7765960653f8368e`.

| Harness | Seconds | Cycles | Initial KiB | Final KiB | Growth | Limit |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Baseline | 600 | 1110 | 91688 | 111600 | 21.7% | Failed |
| First-error change alone | 600 | 1106 | 90816 | 108804 | 19.8% | Passed |
| With diagnostics | 600 | 1107 | 91104 | 111656 | 22.6% | Failed |
| Baseline | 3600 | 6650 | 90780 | 136472 | 50.3% | Failed |
| With diagnostics | 3600 | 6660 | 90892 | 135464 | 49.0% | Failed |

The intermediate run removed the automatic refresh retry. Although the
ten-minute soak passed, Docker never published the PostgreSQL port for a
separate bounded test. That suite failed. The bounded test passed in the
revised suite. The short PR run finished 56 cycles with 6.2% growth.

The [RSS samples](soak.csv) include all periodic readings. Blank component
fields mean that only total RSS was logged. The final row comparisons
matched in both one-hour runs. Both failed on memory growth.

### After integrating the capture changes

The rows labeled `integrated` use the same test at
`61ce45593a9b17fa5fb494825a24d217c363f1b7` with the runtime from
`8d84f1aa179b2d7f0151a0c7ad24bac0ef0be265`. The new image ID was
`sha256:b80f46633e063c94925dd2323ea0a6c379ca67ed25bc73a912ff4bc7811c4a93`.
Some local validation and performance tests ran at the same time.

| Seconds | Cycles | Initial KiB | Final KiB | Growth | Limit |
| ---: | ---: | ---: | ---: | ---: | --- |
| 30 | 53 | 91020 | 98980 | 8.7% | Passed |
| 600 | 1067 | 90244 | 106780 | 18.3% | Passed |
| 3600 | 6546 | 90840 | 136812 | 50.6% | Failed |

All final row comparisons passed. Over the hour, shared RSS increased by
32,956 KiB and anonymous RSS by 13,016 KiB. File-backed RSS stayed at
22,372 KiB. The ten-minute pass did not predict the one-hour result.

## Isolating memory growth

Run the [profile](profile.sh) in fresh disposable containers. The first six
modes use the stock PostgreSQL 18.7 image pinned by the E2E Dockerfile.
Each checks that pg_trickle is absent and no libraries are preloaded.
The last two use the built E2E image. Each container has two CPUs and
2 GiB RAM. The role needs access to the backend's Linux `/proc/self/status`.

```sh
for mode in native create select analyze drop reuse projection aggregate; do
  bash benchmarks/consumer-boundaries/soak/profile.sh "$mode" > "$mode.csv" || break
done
```

Each cycle updates 50 of 200 rows in round-robin order, commits and performs
a second transaction. The PostgreSQL controls run a grouped query on the
base table. The stream modes refresh one differential stream on the same
connection with scheduling off. They check every manual refresh history
entry for a nonempty differential result without full fallback and compare
the final public columns with PostgreSQL using `EXCEPT ALL` both ways.

[Raw profiles](profiles.csv) contain 101 samples per mode. Time is cumulative
wall time. Each row includes total resident memory, anonymous and shared
resident memory, bytes used and reserved by PostgreSQL's CacheMemoryContext
and bytes used across PostgreSQL memory contexts. The first sample follows
cycle 15. The last sample follows cycle 50,000 for controls and 4,000 for
streams. The different lengths and workloads preclude comparing throughput
across those two groups.

| Mode | Second transaction | Cache bytes at 15 | Cache bytes at end | Final RSS KiB |
| --- | --- | ---: | ---: | ---: |
| native | Base query alone | 655400 | 655400 | 29368 |
| create | Create temp table, drop on commit | 678552 | 678552 | 158948 |
| select | Also sum one temp column | 684672 | 23173896 | 180904 |
| analyze | Analyze before the sum | 678552 | 678552 | 165560 |
| drop | Drop explicitly after the sum | 684672 | 23173896 | 151008 |
| reuse | Truncate, refill and sum the same temp table | 655808 | 655808 | 41084 |
| projection | Refresh id, group and value | 1804824 | 3513896 | 188888 |
| aggregate | Refresh grouped sum and count | 1863072 | 8976296 | 194528 |

In the ten-minute diagnostic run, shared pages accounted for 15,664 of the
20,552 KiB increase. PostgreSQL alone also grew its cache when querying
fresh temporary tables. Analyzing the table before reading kept this cache
flat while RSS still increased. These controls do not establish which
extension statements account for the growth. A useful next comparison is
to sample cache usage around each individual staging statement for one
fixed input. Keep total RSS as the qualification measure.

## A single backend over 100,000 refreshes

Use the [sustained run](sustained.sh) to test whether the cache levels off.
Each command starts a fresh container with two CPUs, 2 GiB RAM and scheduling
disabled. Each call makes 100 updates to batches of 50 rows, with one source
commit and one manual differential refresh commit per batch. For a smoke
test use two calls. The recorded runs used 1,000 each.

```sh
bash benchmarks/consumer-boundaries/soak/sustained.sh pg_trickle_e2e:latest on 1000 > vector.csv
bash benchmarks/consumer-boundaries/soak/sustained.sh pg_trickle_e2e:latest off 1000 > merge.csv
```

The session setting `pg_trickle.aggregate_fast_path` selects the path.
Both runs used the integrated image above, with other work on the host.
Each call checks the backend PID, every source value, 100 nonempty
differential refreshes with the requested strategy and no full fallback,
and the public result against native SQL using `EXCEPT ALL` both ways.
All 2,000 comparisons passed. The [samples](sustained.csv.gz) contain
the two runs in order, with one CSV header. The replay script suppresses
an initial blank line and names the temporary procedure `measure_refreshes`.

| Strategy | Cache bytes at 100 | At 50,000 | At 100,000 | Final RSS KiB | Final anonymous KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| vector_agg | 2048264 | 89154624 | 176383816 | 360136 | 194376 |
| merge | 1888720 | 23745288 | 45597688 | 230532 | 64884 |

CacheMemoryContext usage rose by 1,745 and 437 bytes per refresh respectively
over the final 50,000. Shared RSS changed by less than 500 KiB on either
path in that interval. Both paths slowed. Comparing the first and last ten
calls, median per-call refresh p95 including commit rose from 22.38 to
61.00 ms for vector_agg and 22.35 to 52.49 ms for merge. The history table
also grew during each run. These observations cannot isolate the effect of
cache growth on latency. The stability test and its 20% limit still apply.

### Same workload after scratch catalog cleanup

[Follow-up samples](sustained-after.csv.gz) use the same commands in reverse
order, merge first. The runtime matches `06999df4499a3298b27c6db727bc363f5bb3a7ce`
and the image ID is
`sha256:ffdeb73ddd45123ae498a2e97cba84fcf8f549d43655d352c55fcd3d58f0cf31`.
The harness was `aea3fe8c0893e3f93cfd460cd124aa36d3d0f67d`.
Both runs completed on December 27, 2026. All 2,000 comparisons passed.
An earlier incomplete capture lost its output file and is excluded.

| Strategy | Cache bytes at 100 | At 50,000 | At 100,000 | Final RSS KiB | Final anonymous KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| merge | 1844048 | 1898688 | 1900304 | 186976 | 21368 |
| vector_agg | 1868864 | 1923376 | 1926056 | 187288 | 21648 |

Over the last 50,000 refreshes, cache use rose by 1,616 bytes on merge
and 2,680 on vector_agg. Median per-call p95 from the first to last ten
calls rose from 34.63 to 65.92 ms on merge and from 22.85 to 53.74 ms
on vector_agg. Late merge p95 was higher than in the earlier run.
The host was shared and the revisions include other changes. These
single runs cannot establish a throughput improvement.

The separate one-hour stability workload still failed its 20% RSS limit
on this image. The backend grew from 91,096 to 124,620 KiB in 6,490 cycles
despite all five final comparisons matching. Shared pages accounted for
31,920 KiB of that increase and anonymous memory for 1,604 KiB. The
original log was lost after measurement. See [the stability report](https://github.com/trickle-labs/pg-trickle/issues/1880)
for the commands and comparison with the earlier runtime.

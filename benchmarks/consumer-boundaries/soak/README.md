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

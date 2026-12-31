# Scheduler ready-queue evidence

See the [investigation and decisions](../../plans/performance/REPORT_SCHEDULER_READY_QUEUE.md). These are local development measurements for [#1684](https://github.com/trickle-labs/pg-trickle/issues/1684). Release qualification and CI selection are unchanged.

## Reproduce the baseline

Use the package lockfile and macOS linker settings at `0d94eb230c20a224aa8ee64a7900c85e46a12ffa`. Run from the repository root. Use a fresh output directory per invocation.

```sh
export PATH=/opt/homebrew/bin:$PATH
out=$(mktemp -d)
BENCH_EXEC_DIR="$out/base" BENCH_BINARY_MANIFEST="$out/base.json" \
  CRITERION_HOME="$out/extended" scripts/run_benchmarks.sh scheduler_bench -- \
  '^ready_' --warm-up-time 0.1 --measurement-time 0.25 --sample-size 30 \
  --nresamples 3000 --noplot
```

The earlier pilot used main `cfe3e819cf2bf763aeceaab7667e2c0b0e533916` and the same script with `--list` to build. Invoke that executable with the generated stub in `DYLD_INSERT_LIBRARIES` and arguments `--bench ready_queue_sort --noplot --warm-up-time 0.4 --measurement-time 1 --sample-size 50 --nresamples 5000`.

The host was an Apple M1 Pro, ten cores, 32 GiB, macOS 27.2.1 (26B131), native aarch64-apple-darwin. Rust 1.100.1 (20ddd0171), Cargo 1.100.1 (3acc79c0c), Python 3.15.3, Criterion 0.5.1, pgrx 0.18.0. Cargo bench used pg18, opt-level 3, fat LTO and one codegen unit. No profile or flag overrides. See the manifests for lockfile, compiler settings, stub and executable digests.

## Reproduce the exploratory comparisons

Start from the fixture revision above. In a disposable benchmark copy, select a sorter once per invocation by function pointer. Use the production function for baseline. For the alternatives copy the function with the same key closure and change only the sorting operation as described in the report. For the borrowed case prepare a second order outside the loop, benchmark `black_box(black_box(&stored).as_slice())`, and include a fresh traversal after the build in the corresponding rebuild case. Leave cycle errors visible. Assert complete output equality for every sort fixture and use the same candidates in the seven `test_sort_priority` cases. No alternative sorter is linked into the extension for the experiment.

Use `BENCH_EXEC_DIR` and `BENCH_BINARY_MANIFEST` as above with `--list` to build. The paired runner in the archive expects that directory to be called `trial` and the manifest `trial.json` beside the runner. Execute `PYTHONPATH=. python3 "$out/pairs.py"` from the repository root. Each variant's results file contains its seed, execution order, filter, full command, per-pair means, differences and warnings. The same executable, working directory and preload path are used on both sides. All 100 samples are required. Warm-up was 120 ms and the target measurement was 320 ms. Criterion automatically extended slow rebuild cases. The trials do not meet release timing requirements.

| Variant | Seed | Order, B for baseline and C for candidate | Cases |
|---|---:|---|---:|
| reuse | 15800776592581787102 | CB BC BC | 20 |
| cached | 582780949747725036 | BC BC CB | 24 |
| bucket | 8799163726821098339 | BC CB CB | 24 |
| simple | 14716762901664033254 | CB BC BC | 4 |
| combined | 16079478867563104079 | BC CB CB | 72 |

The allocation results prompted a separate comparison with both changes together. In the temporary benchmark replace the simple variant's stable key sort with a stable cached-key sort on the same contiguous slice. Select it as `combined`, build into `combo` with `combo.json` and use `combine.py` instead of `pairs.py`. This comparison overlapped local Testcontainers runs. Both sides ran with that background workload. The first four trials ran before the 500-stream workload.

For allocation counts, use a separate build with a forwarding System allocator. Count calls and requested bytes from alloc and realloc with relaxed atomic counters. Clone the input, clear both counters, call the sorter once, read the counters before dropping the result and print outside the measured call. Run with `--list` so the fixture checks run without Criterion timings. See the ALLOC lines in meter.log.

## Reproduce the installed profile

Use disposable copies of the main revision above for the instrumented source and workload. Apply the archived `instrument.py` from the root of the source copy. It inserts timers only. Build with the original lockfile, vendor directory, verification files, tests and control file present. Use the matching Linux AMD64 builder. The test harness uses a dedicated Testcontainer and restarts PostgreSQL to preload pg_stat_statements with tracking set to all.

```sh
docker build --platform linux/amd64 -f tests/Dockerfile.e2e \
  -t pg_trickle_e2e:rq1684-probe-amd64 .
```

In the workload copy, copy the archived `profile.rs` or `large.rs` to `tests/rq1684_profile.rs`. Run with a new output directory for each series, named db and db500 respectively next to the extracted analysis script.

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:rq1684-probe-amd64 RQ_DIR="$out/db" \
  scripts/run_e2e_tests.sh --test rq1684_profile \
  -E 'test(=test_scheduler_idle_catalog_scaling_and_fresh_state)' \
  --retries 0 --no-fail-fast
python3 "$out/tabdb.py"
```

Image `sha256:7e5f1af60aeccb756124ecd02a68cd01a881c4c761af0c0e70f6ac31d5754145`, installed library SHA-256 `802d15240438c4b8b5be419a1021d1990630fac7cd3f1f72c6fb0d95704687b4`. Rust 1.100.1 x86_64-unknown-linux-gnu, release pg18. PostgreSQL 18.7 Debian 18.7-1.pgdg12+2, logical WAL, commit timestamps enabled, max_worker_processes 128. Process ticks use 100 Hz from getconf CLK_TCK. The profiling image is distinct from the uninstrumented test image.

Each text file starts with scheduler process stat samples before and after the window. RQ1684 fields are tick ID, unit count, due checks, live probes, ready, deferred, traversal, batch, discovery, due, Shadow, in-flight, tier, sort, selection, reset, clock calibration and in-flight count. Durations are ns. TICK1684 gives ID and active ns. JSON files contain normalized SQL, calls, rows and total execution ms. Use the raw SQL windows separately from clock samples.

## Verify the recorded measurements

The [archive](samples.tar.gz) has SHA-256 `46682f3cb64609093edb546e2936b9a37b244564dc792d6f535c8e743d5b1bbe`. It contains 16 pilot and 92 expanded estimates, 864 paired estimates, the corresponding samples and outlier fences, eight database windows, instrumentation, workload drivers, build manifests and selected logs. Absolute host paths and unrelated process statistics were removed from logs. Experimental source digests identify the disposable variants. The variants themselves are excluded. For a new run, set `VARIANT` to the runner's variant name or `baseline` and keep the same selector outside Criterion's loop. Copy the runners to a fresh directory before rerunning so the original results remain intact.

From the repository root, check the archive digest and replay the database tables and all 144 comparisons with the existing qualification code.

```sh
archive=benchmarks/scheduler-ready-queue/samples.tar.gz
shasum -a 256 "$archive"
record=$(mktemp -d)
tar -xzf "$archive" -C "$record"
python3 "$record/tabdb.py"
python3 - "$record" <<'PY'
import json, sys
from pathlib import Path
from scripts.criterion_regression_check import (
    compare_paired_estimates, load_estimate, paired_order_for_seed, paired_order_seed
)

for name in ("reuse", "cached", "bucket", "simple", "combined"):
    folder = Path(sys.argv[1]) / name
    report = json.loads((folder / "results.json").read_text())
    order = paired_order_for_seed(paired_order_seed("1684", name))
    assert list(order) == report["execution_order"]
    samples = []
    for index, side in enumerate(order):
        estimates = {}
        for path in (folder / str(index)).rglob("new/estimates.json"):
            key = json.loads((path.parent / "benchmark.json").read_text())["full_id"]
            raw = json.loads((path.parent / "sample.json").read_text())
            assert len(raw["times"]) == len(raw["iters"]) == 100
            estimates[key] = load_estimate(path)
        samples.append(dict(side=side, estimates=estimates))
    check = compare_paired_estimates(samples, execution_order=order)
    assert check["benchmarks"] == report["benchmarks"]
    print(name, len(check["benchmarks"]))
PY
```

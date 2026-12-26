# Bounded construction evidence · 26 December 2026

[Approved comparison](https://github.com/trickle-labs/pg-trickle/issues/1851#issuecomment-8089997762) · [Interpretation](../../../../plans/performance/REPORT_FULL_REFRESH_CONSTRUCTION_SCREEN.md)

**NO-GO to reopen Experiment 1.** A memory guard stopped arm 3 during the exact comparison. Two arms verified, zero large pairs. Arms 4–10 were never started.

This archive is a record of a closed experimental budget. The Python driver is included as executed. Do not start additional arms from this record. All data are synthetic.

## Inspect without Docker

From this directory use a fresh extraction directory. Use Python 3.12 or newer. The analysis reads only the captured files and checks cardinalities, snapshot identities, interval totals, plans and recorded resource limits. It requires the recorded memory failure and excludes the unverified arm from paired results. Its sensitivity calculations are arithmetic. The archive includes the historical workload generator, identified by SHA-256 in the driver.

```sh
shasum -a 256 -c SHA256SUMS
work=$(mktemp -d)
tar -xzf raw.tar.gz -C "$work"
(cd "$work" && shasum -a 256 -c MANIFEST.sha256 && python3 analyze.py > replay.json)
diff -u analysis.json "$work/replay.json"
```

- `arm-*/events.jsonl` contains monotonic seconds since arm admission, wall time, state, connection PIDs, commands, durations, counts and probes. The `sample` array is server time, WAL insert LSN, retained WAL file bytes, top-level temp file bytes, pairs of buffer heap/total bytes, backend observations, index progress, unrelated refresh time and checkpoint count. Backend fields f1–f7 mean PID, application name, state, wait type, wait, xmin and blocker PIDs where lock waiting.
- `resources.vm` records Docker VM free bytes, MemAvailable, cgroup memory current and peak, CPU, memory events, I/O and process RSS. `host_free` is contemporaneous free space on the host data mount. Host deltas and LSN changes include other work. Sampling may miss peaks. A restart separates initial setup and the large cold runs.
- `reader*.csv.gz` gives start seconds and elapsed seconds for two-query reader iterations. The first four are silver and the final two gold. `analysis.json` reports count, median and maximum in ms per reader. Transaction time is distinct from lock wait.
- `server.log.gz` includes PG plans and shutdown diagnostics. `files.tsv.gz` inventories the stopped fixture before disposal. Setup SQL, psql output, process logs, image build output, environment versions and driver are included. No runtime tables or retained quarantine volumes were reused. `attempt-3.log` shows the main thread interrupt. See the earlier `failed` event and preceding `resources` record for its cause. The shutdown messages are retained.

## Binding and invocation record

The build used a clean detached checkout of `f28cef3e04b97fc7bebab8a1a7d5404912882887` and the existing `tests/Dockerfile.e2e` without unsafe features. The [archived driver](https://github.com/trickle-labs/pg-trickle/blob/6655a9bf2f4510ce53b4518eab6ee30fcaa654aa/benchmarks/full-refresh-availability/run.py) supplied the source and query generators only. Docker used linux/amd64 on the arm64 host, PGDATA on an isolated host bind mount, loopback-only random ports, new data directories, and one disposable Python Testcontainer per arm. The harness performs its own teardown. No local PostgreSQL instance participated.

The recorded commands below use `D` for the isolated campaign directory. Arm numbers 1, 2 and 3 were supplied separately after reviewing its predecessor. The driver refuses an existing arm directory and checks the fixed absolute two-hour deadline. The archived deadline is final.

```sh
git show 6655a9bf:benchmarks/full-refresh-availability/run.py > "$D/historical.py"
uv venv --cache-dir "$D/cache" --python /opt/homebrew/bin/python3.14 "$D/env"
uv pip install --cache-dir "$D/cache" --python "$D/env/bin/python" testcontainers 'psycopg[binary]'
(cd "$D/base" && docker build --progress plain --platform linux/amd64 --label org.opencontainers.image.revision=f28cef3e04b97fc7bebab8a1a7d5404912882887 --iidfile "$D/iid" -t pg_trickle_e2e:screen1851-f28cef3e -f tests/Dockerfile.e2e .)
cd "$D"
DOCKER_HOST=unix:///Users/grove/.docker/run/docker.sock TESTCONTAINERS_RYUK_DISABLED=true env/bin/python -u screen.py "$arm" > "attempt-$arm.log" 2>&1
env/bin/python analyze.py > analysis.json
```

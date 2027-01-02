# N1 admission stopped before PostgreSQL

**NO-GO · HARNESS_FAILURE · zero of five arms started.** The owner approved one conditional attempt under the [N1 contract](https://github.com/trickle-labs/pg-trickle/issues/1855#issuecomment-8093807113). Docker rejected the dedicated APFS quota mount on the first non-database fault control. No comparison, database startup, alternative mount, retry or follow-up. This leaves A2 correctness unknown.

[Architecture and accounting](https://github.com/trickle-labs/pg-trickle/issues/1853#issuecomment-8093628511) · [Snapshot and retention protocol](https://github.com/trickle-labs/pg-trickle/issues/1854#issuecomment-8093724138) · [Pinned research baseline](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_NON_MONOLITHIC_REASSESSMENT.md)

## What ran

1. Preflight source `406e7c20b2b69b08ba4dac1392b815b6ede69d58` against `ccb6c03481d2e8392516bae130c9d70de7e6af9d`. Docker image identity and source label matched the archived PG 18.7 image. The normal binary verifier reproduced SHA-256 `48634c9635fe0b9ec83ef4f1827b51af7f3362c180129c58d18de11ad0edd7de`. No verifier workload ran.
2. The offline setting checker accepted 12 synthetic roles and rejected 36 absent, zero or 100 ms timeouts. It identified the archived 186.160 ms gap. This checks fixtures only. The proposed connection factory replaces separate setup psql, requires 25 ms at server and client startup and checks effective settings. [Scheduler limits](https://github.com/trickle-labs/pg-trickle/blob/f28cef3e04b97fc7bebab8a1a7d5404912882887/src/config/scheduler.rs#L907-L915) start at 100 ms and [override the session locally](https://github.com/trickle-labs/pg-trickle/blob/f28cef3e04b97fc7bebab8a1a7d5404912882887/src/scheduler/mod.rs#L3800-L3828). The research config therefore disables scheduler dispatch and would need guarded manual differential sessions at the original cadences. This cannot establish scheduled-worker qualification.
3. The new monitor isolates sampling on CPU 0 with pre-opened counters, a shared memory ring, separate batch writer and watchdog. At 13:18:29 UTC Docker created the control container but returned HTTP 500 on start, reporting `mkdir .../volume: file exists`. The host had mounted the fresh 18 GiB image there successfully. No evidence identifies the underlying Docker mount failure more precisely. No guest samples, injected failures, 5 s stress verdict, high waters, effective session checks, lock conflict or cancellation result exist. No previously failed experiment was rerun.
4. Container removal verified by 13:18:31 UTC. The exact ID and run label both returned no containers. Only the run token was present on the verified volume. Normal detach and removal of that task image finished by 13:18:58 UTC. This is cleanup of a rejected start, not a cancellation pass. See [commands](commands.txt), [raw first failure](preflight.log) and [cleanup](cleanup.log).

The approved live limits were 5 s maximum commit-to-visible lag, refresh p95 ≤2 s and ≤1.25× matched live-alone p95, unrelated 1 Hz stream lag ≤3 s and service above arrivals over each matched catch-up interval and the full drain. None was measured.

## Independent timing concern

[Offline sensitivity](forecast.json) after stopping applies the [archived installed verifier rates](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results/1852-probe-20261226/README.md) to serial checks. Use the slower measured combined throughput and larger frame width per object. Assume eight equal seed ranges with warmup growth in the last range, one inter-wave advance and one final alignment. Compare the built prefix and live at each of ten cuts, then five silver cycles and six gold checks including publication. Carry forward historical setup and construction and keep 35 s for teardown.

| Seed | Comparison seconds | Estimated seconds including reserve | Arm ceiling |
|---|---:|---:|---:|
| 20K | 57.33 | 120.42 | 150 |
| 200K | 229.69 | 310.93 | 300 |

The 200K case misses even before crediting any post-warmup growth, separate residual proof, added contention or matched index control. These are model inputs, not measured N1 durations or a universal lower bound. The 20K estimate cannot prove admission. The mount rejection was the actual first failure.

## Reproduce offline only

From this directory in a checkout containing the pinned research commit, use Python 3.14. No database or Docker command is needed.

```sh
set -eu
shasum -a 256 -c MANIFEST.sha256
tmp=$(mktemp -d)
ref=34d5d57104eb6f4d5868e0b65b8c65b03dfd2579:benchmarks/full-refresh-availability/results
git show "$ref/1852-index-order-control-20261226/raw.tar.gz" | tar xOf - arm-04/watch > "$tmp/failed.watch"
git show "$ref/1852-probe-20261226/analysis.json" > "$tmp/stage-a.json"
python3 -B ../../n1/audit.py offline "$tmp/failed.watch" > "$tmp/settings"
head -1 preflight.log | python3 -m json.tool --indent 2 | cmp - "$tmp/settings"
rc=0
python3 -B ../../n1/audit.py forecast "$tmp/stage-a.json" > "$tmp/model" || rc=$?
test "$rc" = 2
cmp forecast.json "$tmp/model"
grep -F 'error while creating mount source path' preflight.log
```

No complete database driver was admitted or established. Rolling visibility, key changes, live advancement, segment release, downstream subtraction and all negative controls remain unproved. Locked FULL remains default and Shadow contained. Experiment 1 remains FAIL and 2–5 BLOCKED. No change to the scale rejection, independent crash proof or safety gates. Further attempts require new owner authorization.

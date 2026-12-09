# FULL refresh availability qualification

This harness compares the locked FULL path with the Phase 3 shadow FULL path
on the original `#1486` shape: two 61-column sources split 92:8, a wide
`UNION ALL` silver stream table with computed projections and reporting
indexes, a deferred silver-to-gold `SUM`/`COUNT` consumer, and an unrelated
stream table. The deterministic fixture uses 52 three-character payload
columns so the 25M-row silver relation can be checked against the original
approximately 11 GB size.

It uses only Python's standard library plus Docker, `psql`, and PostgreSQL 18's
`pgbench`. Run the bounded smoke case with:

```sh
python3 benchmarks/full-refresh-availability/run.py --rows 100000 --mode insert
```

For full-scale qualification, use the coordinator below; it builds the image
and enforces the aggregate deadline and disk watchdog. Do not launch a 25M arm
directly with `run.py`.

The supported scales are 100K, 1M, 5M, and 25M rows. `--mode both` runs both
insert-only and mixed insert/update/delete workloads. Each mode gets a fresh
dataset for each refresh strategy; the two attempts use the same image,
container limits, PostgreSQL settings, data generator, workload seed, and
client counts. Use `--mode insert` or `--mode mixed` for a single workload.
`--rows 100000 --mode insert` is a harness smoke run only and cannot qualify
production scale.

The runner uses statement-level CDC, two source writer clients paced at 5
transactions/second, one unrelated-table writer at 1 transaction/second, and
unpaced silver and gold readers. It waits for a committed source write before
starting each refresh, and keeps source writes running through shadow catch-up.
Silver remains configured as DIFFERENTIAL in both arms. In the locked arm's
measured transaction, the runner calls `pgtrickle.reinitialize_stream_table`
and then `pgtrickle.refresh_stream_table` while the workload is active. Keeping
both calls in one transaction prevents the scheduler from consuming the
reinitialization request first. This uses the supported reinitialization flag
to guarantee a locked FULL even when concurrent writers hold back the
differential frontier, and keeps the configured mode DIFFERENTIAL for the
five-cycle check. The runner rejects a locked call unless its output identifies
an actual FULL refresh.
After the shadow baseline frontier is recorded, it also commits one fixed update
to a known source row as a catch-up witness. This separately recorded probe
ensures the CDC catch-up query is exercised when the build reaches that phase;
it is not included in the `pgbench` writer latency percentiles. The seeded
pgbench workload remains the same for locked and shadow attempts.
The 1,000–20,000 row batch range, seeds, settings, and startup observation are
recorded with each run. Delta SQL uses the same explicit 256 MiB `work_mem`
override in both strategy arms so shadow catch-up can honor the configured
delta memory setting. The unrelated stream runs on a one-second schedule so
the run captures its progress during both short and long refreshes. The
measured streams and oracle references use a seven-day schedule outside the
deliberate five-cycle differential phase, so a long 25M run cannot trigger an
extra scheduled FULL while its exact oracle is being checked.

The runner anchors source `ingested_at` values at setup completion, so freshness
starts from the populated baseline rather than the harness process start. It
samples source commit progress from `pg_stat_activity` and target freshness
from the silver stream table's committed `data_timestamp`. Retained change
buffer rows use PostgreSQL's live table-statistics estimate; heap and total relation bytes
come from relation size metadata. These samples avoid scans of the 25M-row
tables. The runner also records per-transaction `pgbench` latency logs, sampled
lock waiters and holders, WAL and disk samples, shadow lifecycle rows
(including unsuccessful builds), all PostgreSQL settings, hardware and
container details, and the PostgreSQL log. Raw text logs and samples are stored
as `.gz` files to keep them publishable; read them with `gzip -dc file.gz`.
`auto_explain` is enabled for
nested worker statements with `ANALYZE` and buffer reporting at a 10 ms
threshold. Lock sampling runs every 0.1 seconds and resource sampling every 10
seconds without parallel workers. The log is the plan evidence source for bulk construction,
catch-up, diff staging, and later
differential refreshes. `pg_stat_statements` deltas explicitly check for
`CREATE TEMP TABLE pg_temp."__pgt_bound_%"` during the real silver-to-gold
refresh cycles from #1552. Each completed gold differential refresh must also
report `bounded_sources_staged=0` in `pgt_refresh_history`; missing telemetry
or any staged bounded source fails this check for the delta-only SUM/COUNT
consumer. Every pgbench stdout log is checked for SQL
`ERROR`, `FATAL`, or `PANIC` messages; any such message fails workload
coverage. The five-cycle history includes the final drain refreshes and fails
if silver or gold uses a non-differential action, so a FULL refresh cannot
conceal a differential propagation defect.

Catch-up plan summaries distinguish CDC temp-table creation, DVM delta
materialization, and shadow application. `bounded_source_dvm_plan_records`
counts DVM plan query texts that invoke `pgtrickle._bounded_stage_scan`; it is
a plan-presence signal, not an exact row or backlog count. Catch-up round logs
mark whether the bounded pending-CDC probe ran; HeldBack rounds use
`pending_probe_sampled=false` and `pending_cdc_rows_capped=-1`. Shadow evidence
is incomplete unless every round reports a valid sampled or unsampled state.

At cutover and after five or more later differential refreshes, the runner
records the committed source frontier and independently reconstructs each base
table at that exact LSN: unchanged current rows plus the first post-frontier
CDC image per primary key when that event is a delete. It materializes that
state into separate reference source tables, builds a locked FULL silver
reference and a differential gold reference from them, then uses symmetric
full outer joins on row identities after proving actual `__pgt_row_id` values
are unique, with `IS DISTINCT FROM` over silver and gold output columns. This
data check works with the topology's nonunique row-ID index while still
rejecting duplicate identities before joining. The gold reference
carries differential aggregate state so matching internal state columns are
compared too; the numeric finite subtotal inside special-state JSON is compared
as `NUMERIC`, with raw JSON differences retained in the results. Mismatched
internal schemas or duplicate row IDs fail the check. A database self-check
exercises equal, different, missing, `NULL`, and duplicate-ID comparisons, then
executes the same frontier-source CTE against a synthetic 61-column CDC buffer.
That reconstruction check covers unchanged rows, insert, update, delete,
repeated update, delete/reinsert, and a change exactly at the frontier; it
compares all columns as multisets before any workload data is loaded. Reference
tables are removed before the five-cycle `#1552` workload so gold remains
silver's only consumer during those cycles.

Raw run artifacts are written under `benchmarks/full-refresh-availability/results/`.
The run report is appended to `plans/PLAN_FULL_REFRESH_AVAILABILITY.md`; failed,
deferred, aborted, and infrastructure-incomplete attempts remain in the report
and availability samples. The runner marks reduced runs as `NOT_QUALIFIED` and
does not infer production qualification from them. Only a 25M run covering both
workloads can qualify; it must also match the original approximately 11 GB
scale, have 2.5x disk headroom for every attempt, complete every build and
correctness check, and capture actual buffer plans for every required phase.

The plan append records per-attempt latency percentiles, queue/hold/commit
times, freshness, unrelated-stream progress, WAL, temporary I/O, host disk,
retention-pin growth, and analyzed buffer-plan counts. Completion and
correctness rates retain every attempt in their denominator, including aborted
or failed shadow builds.

The runner first verifies the extension default is `locked`. It then sets
`locked` for locked arms and `shadow_required` for explicit shadow arms using
`ALTER SYSTEM` plus `pg_reload_conf()`, verifies the effective setting, and
restores `locked` before cleanup. Shadow arms cannot silently pass via a
locked fallback. The container has explicit 10-CPU and 8-GiB limits. The
qualification-only profile sets a 7,200-second build limit, a 16-GiB pin limit,
and 20 catch-up rounds for both strategy arms; it retains the 3-round
no-progress limit, 10,000-row cutover threshold, and 2.5x disk preflight.
These do not change extension defaults; `pg_trickle.shadow_max_catchup_rounds`
remains 10 in production. The runner verifies the worker reports 20 rounds.

At 25M, an arm passes only when the availability monitor ran, source/reader
traffic and freshness were sampled, an unrelated `other_st` refresh completed
during the measured FULL, and no workload SQL errors occurred. Locked controls
must show source-writer and silver-reader blocking; shadow arms must show no
sampled source-writer or silver-reader wait and no silver-reader wait at the
50 ms server-log threshold. The report includes unrelated refresh duration and
completion-gap measurements. The lock sampler is 10 Hz, so its `0 ms` result
means no wait was sampled; `log_lock_waits` gives a separate 50 ms threshold.
These measurement limits are recorded with each gate result. The 25M coordinator rejects an arm
unless this availability gate passes, in addition to the exact-oracle,
differential-cycle, resource, and plan gates.

Useful options:

```sh
python3 benchmarks/full-refresh-availability/run.py --help
python3 benchmarks/full-refresh-availability/run.py --rows 1000000 --mode mixed --seed 1561
```

Keep the full raw artifact directory when sharing results. Do not report a
reduced-size smoke run as production qualification.

## #1612 bounded catch-up preparation

The 2026-12-08 insert-only 25M shadow attempt failed after ten progressing
rounds with `SHADOW_CATCHUP_NONCONVERGENT`. It ran for 3,450,494 ms (57.5
minutes) against the 7,200-second limit. Peak retained CDC buffer sample was
about 5.85 GB, below the 16-GiB limit; transient HeldBack rounds did not reach
the three-round no-progress limit. `last_catchup_rows=87000` is applied
output-delta cardinality, not remaining backlog.

Saved actual plans show staged CDC window sizes shrinking across rounds (6.115M
to 87K rows), while DVM delta materialization and shadow application dominated
time. The first delta materialization took about 438 seconds and wrote about
7.51 GiB of temp blocks; total cumulative temp writes across ten rounds were
about 19.49 GiB. CDC staging took seconds. The bounded pending-CDC probe only
distinguishes `<= 10,000` from `> 10,000` (saturated result 10,001). Exact
residual backlog and its trend are unknown; shrinking staged windows alone do
not prove convergence.

The first-round retained plan estimated the staged CDC scan within 0.03% of
actual (6,113,761 estimated vs. 6,115,002 actual), but estimated only 94 rows
at later `WindowAgg` nodes and 1,000 at the outer nested loop, each producing
6,115,002 rows. A wide external merge sort used 3,783,072 kB of disk. The
statement read 983,431 and wrote 984,442 temporary 8 KiB blocks. This points
to cardinality-estimation loss and spill in DVM image weighting/deduplication,
not missing statistics on the staged CDC table. The plan also shows a
`generate_series` Function Scan called 6,115,002 times with one row per call;
its independent wall-time contribution is not established. Preserve the
configuration-only 20-round trial as the next experiment; if it times out,
compare new actual plans and generated query shapes before changing DVM.

Keep the #1552 lazy bounded-source behavior. `DeltaStage::ensure_bounded_sources`
stages a source only when generated DVM SQL requires it. Completed 100K checks
recorded zero bounded-source temp-copy calls, but the failed 25M insert arm had
no downstream gold diff stage. The actual 25M deferred silver-to-gold shadow
topology remains unverified. Do not restore full temporary copies of large
relations.

The next attempt uses only the bounded experimental increase to 20 rounds.
Production defaults remain unchanged. Each catch-up round logs fenced frontiers,
estimated CDC input rows, materialized and applied delta rows, bounded pending
rows, pin bytes, remaining budgets, and phase timings. CDC input rows come from
`ANALYZE` statistics and are labeled estimates. EXPLAIN evidence records actual
rows and temp I/O. Neither the saturated pending count nor applied output is
reported as exact backlog. Round exhaustion, HeldBack exhaustion, interruption,
and time or pin exhaustion emit abort events with phase timings and remaining
budgets. The runbook below has not
been executed. Round timestamps are correlated with successful pgbench writer
transactions to estimate incoming CDC event rate: the mean insert batch, plus
two CDC images for a mixed-mode UPDATE and one for DELETE. CDC input estimates
divided by inter-frontier and round durations also estimate catch-up throughput.
Neither estimate provides an exact backlog delta.

### Prepared 25M execution order

Before each arm, verify no `ffavail-1561` container or other qualification job
is active, run `--self-check`, bind the candidate source diff and image ID, and
verify the data volume has the early disk reserve. Before starting PostgreSQL,
the runner requires free space for 2.5x the largest silver size accepted by the
11 GB ±15% scale gate. It starts host-disk sampling before the initial 25M load
and reporting-index builds; the coordinator enforces that reserve during setup,
the runner records a sample inside the setup interval, then sets the threshold
to 2.5x measured silver size before refresh. The pass gate requires that setup
sample as evidence.
The runner enforces one container name, explicit 10-CPU/8-GiB Docker limits,
and a maximum 7,200-second build timeout. It polls pin bytes every ten seconds
and cancels above 16 GiB; PostgreSQL also checks time and pin budgets at round
boundaries and after expensive rounds. The runner records disk free space, temp
files and bytes, WAL, and relation sizes. Do not start without the setup reserve.
Use one active attempt only; do not use `--keep-container`.

Run the bounded coordinator after authorizing the future qualification window:

```sh
python3 benchmarks/full-refresh-availability/qualify-25m-1612.py
```

For a separately authorized insert-only attempt, select just that arm so the
coordinator records every later arm as deferred and cannot advance the matrix:

```sh
python3 benchmarks/full-refresh-availability/qualify-25m-1612.py --single-insert-shadow --qualification-id retry-20261209-a
```

Use a fresh `--qualification-id` for each separately authorized attempt so the
prior incomplete attempt and consumed budget remain unchanged.

Verify a built candidate on an empty PostgreSQL instance without creating a
qualification ledger or starting an arm:

```sh
python3 benchmarks/full-refresh-availability/qualify-25m-1612.py --preflight-only
```

The preflight checks the exact integer pin limit through the same runtime getter
used by shadow catch-up, the startup GUC sources and units, PostgreSQL settings,
container CPU/memory/shared-memory caps, and the existing disk reserve. It exits
with status 2 when Docker's total or currently available memory does not exceed
the configured 8 GiB container cap, because that would leave no memory for Docker
or PostgreSQL overhead. The report keeps the configured container cap separate
from Docker's reported total and currently available memory; passing this check
does not substitute for the attempt's runtime memory telemetry. It refuses to
start while another Docker container or host PostgreSQL process is active. A subsequent authorized attempt must use a fresh
`--qualification-id` so earlier budget and incomplete-attempt records remain
intact.

Only with explicit one-time owner authorization, `--override-memory-gate-once`
can waive Docker total and `MemAvailable` shortfalls for a single insert-shadow
arm. It requires a fresh qualification ID and an explicit prebuilt image; it
keeps the 8 GiB container cap and does not waive CPU, disk, or PostgreSQL profile
checks. Such a run carries additional OOM risk and may not be comparable.

The coordinator's disk watchdog reads the runner's two-second host free-space
samples and cancels the active process group if free space falls below the
current reserve or the samples become more than 25 seconds old. Keep the runner
and coordinator together. The runner rejects a 25M arm unless the coordinator
passes a matching attempt ID; invoking it directly cannot bypass the aggregate
or disk watchdogs. Each coordinator run archives its exact script and SHA256
beside the aggregate ledger and links both from the published summary. Reduced-
size smoke runs remain directly runnable.

The coordinator runs its disk-guard self-check and the small harness
self-check, builds the image, then runs insert shadow (`shadow_required`, seed
1561). It starts mixed shadow (seed 1662) only if insert passes all runner
checks. If mixed shadow passes, it runs mixed locked and insert locked controls
with matching seeds and the same 20-round PostgreSQL profile. It stops on any
failed arm, records later arms as deferred, and does not retry. The runner
requires a worker event reporting 20 rounds and records strategy, frontiers,
phase timings, correctness results, and unsuccessful attempts.

The prior mixed locked refresh completed, but the operator abort interrupted
its oracle before latency samples were published. The prior insert locked
result passed on the same host and seed, but its captured PostgreSQL settings
showed 10 catch-up rounds while the experimental profile uses 20. Although
locked FULL does not read that GUC, it is not an exact configuration match, so
the coordinator reruns insert locked as its fourth arm.

The coordinator runs up to four full-scale attempts: insert shadow, mixed
shadow, mixed locked, and insert locked. It stops after a failed gate and marks
later arms deferred. It enforces one active container, includes image
build/setup in a 12-hour aggregate deadline, and interrupts the active runner
with cleanup reserve when the deadline approaches. Its
`qualification-budget-1612.json` ledger and aggregate summary preserve failed,
aborted, incomplete, and deferred arms. Each shadow attempt also has the
7,200-second runner watchdog. The final sequence is `SCALE_QUALIFIED` only if
all four arms pass and candidate, image, hardware, and PostgreSQL settings
match across arms. A single-arm 25M summary remains `INCOMPLETE` as a
qualification, even if that arm passes.

For operator cancellation, use the mapped port and active stream name recorded
in the run's `build-status.jsonl`:

```sh
psql -h 127.0.0.1 -p "$(docker port ffavail-1561 5432/tcp | sed 's/.*://')" -U postgres -d postgres -c "SELECT pgtrickle.cancel_shadow_refresh(format('%I.%I', pgt_schema, pgt_name)) FROM pgtrickle.pgt_shadow_builds WHERE state NOT IN ('COMPLETED','FAILED','ABORTED') ORDER BY build_id DESC LIMIT 1"
```

Wait for a terminal build state, export lifecycle rows, and confirm no private
shadow relation or retention pin leaked. Keep the attempt as failed or aborted
in the denominator. Never pause writers or force a downstream FULL refresh to
manufacture convergence.

The coordinator labels its container and assigns one owned temp data directory
per attempt. If the runner is force-stopped, it removes only that labeled
container and validated temp directory before recording the attempt; cleanup
errors stop the sequence and remain in the aggregate ledger.

### Decision gates

- Twenty rounds converge and every acceptance check passes: qualify only this
  explicit experimental profile; retain `locked` as the production default.
- Convergence passes correctness but exceeds availability or resource budgets:
  inspect efficiency before changing limits.
- Backlog decreases but the time budget expires: reduce per-round execution cost.
- Backlog stays level or grows: compare catch-up throughput with incoming CDC.
- The pin budget is exhausted: investigate CDC retention and storage.
- HeldBack limit is exhausted: investigate writer fences and transaction behavior.
- Any correctness or frontier violation, leaked pin, or leaked private storage:
  stop and investigate before another attempt.

If the bounded configuration fails, use this optimization order:

1. Reduce DVM materialization temp I/O and spill based on the new plans.
2. Inspect indexed shadow MERGE/DML apply cost and row-identity probes.
3. Investigate SQL planning overhead only if phase timings show it matters;
   current plans point to materialization and apply instead.

No algorithm rewrite is justified by current evidence. Do not add adaptive
batching, insert-only shortcuts, or frontier changes without plan evidence and
correctness coverage.

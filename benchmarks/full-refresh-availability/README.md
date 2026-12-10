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
ordinary qualification profile sets a 5,000,000 signed-image cap, a
7,200-second build limit, a 16-GiB pin limit, and 20 catch-up rounds for both
strategy arms; it retains the 3-round no-progress limit, 10,000-row cutover
threshold, and 2.5x disk preflight. These are harness startup settings;
production defaults remain `locked` and 10 catch-up rounds. The runner verifies
the effective runtime profile, and the worker reports its configured round
count.

At 25M, an arm passes only when the availability monitor ran, source/reader
traffic and freshness were sampled, an unrelated `other_st` refresh completed
during the measured FULL, and no workload SQL errors occurred. Locked controls
must show source-writer and silver-reader blocking. Shadow source-writer waits
are checked against the refresh-attributable phase thresholds in
[Source-writer availability evidence](#source-writer-availability-evidence);
ordinary writer-to-writer contention is reported separately, and uncertain
attribution is inconclusive. Shadow arms must still show no silver-reader wait
at the 50 ms server-log threshold. The report includes unrelated refresh
duration and completion-gap measurements. The lock sampler is 10 Hz; its
interval estimates and `log_lock_waits` records with a 50 ms threshold are
recorded with each gate result. The 25M coordinator rejects an arm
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

The 20-round setting remains qualification-only; production defaults remain
unchanged. Each catch-up round logs fenced frontiers,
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

## Phase 3.5 signed-image profile and resource gate

The observed Phase 3.5 diff contained 18,090,002 signed images: one delete and
18,090,001 inserts. They are required by the old-versus-shadow output
multisets. A 25,000,000-image cap gives 38.2% headroom over that observation;
it is a candidate experimental limit, not a production default or approval to
run. The supported GUC range is the integer interval 0 through 1,000,000,000.
Its Rust setting is an `i32`; the worker accessor clamps that range and returns
an exact `i64`. The harness verifies the runtime integer and command-line
source, and the focused worker test checks that an over-limit worker error
reports the exact configured cap.

The cap applies to the single Phase 3.5 signed-diff relation for the refreshed
stream table. The relation contains one `D` or `I` row per changed output
image, across the complete comparison; an update contributes two images. The
unique-row-ID path matches narrow row IDs and CTIDs, then fetches wide tuples
to compare matched rows. Its SQL `LIMIT cap + 1` bounds signed rows inserted
into the staging relation, but the cap is checked after that comparison and
staging work; it does not preflight the count before wide-tuple reads. Thus it
bounds staged output and fails closed, but it does not bound all comparison
I/O or work. The legacy occurrence path uses the same aggregate cap, which
cannot reset between batches. Shadow baseline construction, catch-up DML,
unrelated stream refreshes, and later downstream refresh cycles do not add to
this Phase 3.5 count. Cutover publishes the already staged rows one-for-one
with a publication LSN; it creates no additional logical images, although that
copy adds heap and WAL work. Any count above the cap aborts and rolls back the
build after at most `cap + 1` signed images have been inserted. The worker
drops the private staging relation before returning the cap error, and common
abort cleanup also removes a registered staged diff if cutover later fails.

No attempt may inherit 25M implicitly. `run.py` and the coordinator default to
5M. `--large-diff-profile` explicitly selects 25M and is accepted only for a
single 25M insert-shadow arm, with a unique coordinator ID and an explicit
immutable `sha256:` image ID. The 5M GUC production default, `locked` strategy,
10-round catch-up default, eligibility, frontiers, downstream semantics, and
correctness gates are unchanged.

The previous failed run used about 122.4 GB of additional disk before staging
and publication completed, with 46.7 GB temp-directory use, 45.0 GB WAL,
7.454 GB retained CDC, and 7,001 seconds of build time. Those values are not a
successful-run budget. This planning allowance reserves simultaneous capacity
from before the initial 25M load; it is a working estimate that still needs
measurement:

| Resource component | Planning allowance | Basis and uncertainty |
|---|---:|---|
| Live heap and indexes | 12 GB | Existing relation targeted at about 11 GB; includes index and tuple overhead. These bytes remain in the footprint after the relation becomes retired. |
| Shadow heap and indexes | 22 GB | Approximate 43.09M-row shadow scaled from the 11 GB target, plus index overhead. |
| Narrow row-matching intermediates | 15 GB | CTID/row-ID pairs, hash state, and possible spill; requires `EXPLAIN` and temp measurement. |
| Wide signed-image staging | 70 GB | At 25M rows and about 1.8 KB planned width, payload is roughly 45 GB; tuple and TOAST widths are unknown. |
| PostgreSQL temporary files | 50 GB | Above the previous 46.7 GB high-water mark; dense diff plans may spill differently. |
| Retained source CDC | 16 GB | Exact configured pin ceiling; physical size can exceed logical payload. |
| WAL and checkpoint churn | 90 GB | Allows staging plus publication writes near twice the observed 45 GB WAL; recycling timing is uncertain. |
| Downstream propagation | 50 GB | CDC and differential work for the gold consumer while the full diff is drained. |
| Retired relation | 12 GB | Same old live relation after cutover; this lifecycle label is not an additional copy beyond the live allowance above. |
| Artifact collection and compression | 2 GB | Logs, EXPLAIN output, checksums, and reports; raw telemetry stays local. |
| Exact frontier oracle | 50 GB | Reference tables, exact multiset comparison, indexes, and temporary work. |
| Cleanup and failure recovery | 25 GB | Space for WAL/temp cleanup, relation drops, and incomplete attempt evidence. |
| **Planned concurrent footprint** | **402 GB** | Capacity reservation, not a measured sum; the live and retired rows count once. |

The unchanged 31.625 GB reserve yields a 433.625 GB arithmetic floor. The
harness uses a rounded 500 GB minimum free-space gate before setup, leaving
about 66 GB beyond that planning allowance. This is not proof that 500 GB is
enough: component peaks overlap differently, TOAST and index sizes are
unmeasured, downstream WAL may outlive source staging, and the exact oracle
has not run against the large frontier. The prior 248 GB free-space reading
does not meet the new gate and cannot justify a successful run. Re-measure all
components on the full candidate before recommending execution. If a future
host cannot sustain this budget, use bounded durable diff segments with one
global aggregate cap, one publication boundary, atomic downstream visibility,
and cleanup tracking; do not reset the cap per segment or weaken the reserve.

The staging and cutover SQL use a transaction-local `statement_timeout` equal
to the remaining 7,200-second build budget. Cancellation aborts that transaction
before the stage is published; the outer worker catches PostgreSQL cancellation
and cleans the private relation. Pin bytes are checked at catch-up round
boundaries and by the runner sampler, so one long catch-up statement can exceed
the pin limit before the next check. Disk headroom is monitored by the
coordinator and can cancel the process group, but no disk watchdog makes a long
PostgreSQL statement resumable. Temp-file and WAL pressure therefore remain
host-level abort risks; the bounded E2E tests cover statement cancellation and
cleanup while preserving the primary termination reason.

### 2026-12-10 phase-based disk reassessment (proposal only; gate unchanged)

The 402 GB table above added component allowances without modeling their phase
lifetimes. It is retained as the historical planning estimate; the following
phase model replaces that arithmetic sum for review. It does not change the
500,000,000,000-byte initial-free-space gate. No successful full-scale staging,
cutover, downstream verification, or exact oracle exists to calibrate this
model. GB below means decimal 10^9 bytes; GiB means 2^30 bytes.

#### Measured starting point and previous-attempt evidence

The prior attempt measured free space before dataset setup. At 14:12:09.233 UTC
it had 248,022,908,928 bytes free. Setup and dataset loading completed at
14:28:59.990 UTC with 221,254,082,560 bytes free, an increase of
26,768,826,368 bytes (26.769 GB). At the start of `STAGING_DIFF` at
15:29:56.930 UTC, free space was 180,647,022,592 bytes: cumulative growth from
the initial sample was 67,375,886,336 bytes (67.376 GB / 62.73 GiB). That
baseline already includes dataset construction, live relations and indexes,
shadow bulk build and indexes, catch-up, retained CDC, WAL, and other setup
writes. Do not add the live and shadow allowances to it again.

The old-path run reached 122,395,410,432 bytes (122.395 GB / 114.01 GiB) of
host growth at 16:25:23.137 UTC. The phase failed at about 16:25:49 UTC with
18,090,002 legitimate signed images, before staging and publication completed.
At 16:24:50, sampled temporary-directory use was 46,716,230,864 bytes
(46.716 GB / 43.50 GiB), database relation-size telemetry was 62,213,912,255
bytes, and the retained CDC relation was 7,454,269,440 bytes for
6,177,841,152 logical pinned bytes. The maximum sampled retained `pg_wal`
footprint was 4,294,967,296 bytes at 15:40:14.229 UTC. These relation, temp,
and WAL measurements overlap host growth samples and must not be summed as
independent totals. The measured refresh interval generated about
45,001,149,469 cumulative WAL bytes; this is write volume, not retained
`pg_wal` storage. The failed run did not measure a successful 25M stage,
cutover, downstream cycles, or exact frontier oracle.

#### Phase lifetimes and peak estimate

| Phase | Expected peak growth | Conservative peak growth | Adverse peak growth | Simultaneous allocations |
|---|---:|---:|---:|---|
| Setup and dataset load | 26.769 GB | 26.769 GB | 26.769 GB | Measured initial relation construction and load. Included in later rows. |
| Shadow build, index, catch-up; at `STAGING_DIFF` entry | 67.376 GB | 67.376 GB | 67.376 GB | Measured cumulative baseline from before dataset setup; includes live and shadow heaps/indexes and prior CDC/WAL. |
| Phase 3.5 matching and staging | 92.989 GB | 189.572 GB | 220.356 GB | Baseline + one staged signed-image relation + temp files + extra CDC physical growth to the pin cap + retained-WAL growth + artifacts. |
| Cutover transaction | 95.898 GB | 199.356 GB | 230.356 GB | Baseline + staged relation and its published change-buffer copy coexisting until commit + extra CDC/WAL + artifacts. No new signed images are created. |
| Exact frontier oracle and downstream cycles | **169.758 GB** | **266.341 GB** | **297.125 GB** | Baseline + one published change buffer + oracle source/reference relations + phase temp files + extra CDC/WAL + downstream allowance + artifacts. This is the modeled peak. |

These are cumulative incremental growth values from the sample before setup,
not additional free-space requirements. The separate phase inputs are:

| Input | Expected | Conservative | Adverse | Basis |
|---|---:|---:|---:|---|
| Entry baseline | 67.376 GB | 67.376 GB | 67.376 GB | Measured at `STAGING_DIFF` entry; includes dataset setup. |
| One signed-image relation | 12.909 GB | 56.500 GB | 70 GB | Expected uses measured CDC physical bytes per image (413.07 B) times 25M and 25% margin. Conservative uses the old plan's estimated 1,808-byte projected row width times 25M and 25% margin. Adverse retains the former 70 GB allowance. None is a measured successful stage. |
| Temporary files at one peak phase | 10 GB | 46.716 GB | 60 GB | 10 GB is an explicit planning assumption, not a 25M extrapolation. Conservative is the prior failed old-path high-water. Adverse allows 28% above it for dense/hash spill and oracle work. `temp_file_limit` was `-1` (unlimited). |
| Additional physical CDC relation growth | 0 GB | 13.275 GB | 13.275 GB | Expected holds at observed high-water. Other scenarios scale measured 7.454 GB relation / 6.178 GB logical pin ratio to the exact 17,179,869,184-byte (16 GiB) pin cap, then subtract the already-counted 7.454 GB. This is a proxy, not an enforced relation-size ceiling. |
| Retained WAL beyond baseline | 0.705 GB | 3.705 GB | 7.705 GB | Assumes physical `pg_wal` totals of 5, 8, and 12 GB versus the measured 4.295 GB high-water. These are planning cases, not caps. |
| Oracle relation copies | 26.769 GB | 26.769 GB | 26.769 GB | Uses measured setup/load growth as a proxy; no full-scale oracle has measured its actual relation/index footprint. |
| Downstream propagation allowance | 50 GB | 50 GB | 50 GB | Retains the previous allowance because the failed attempt never reached downstream publication. It covers the five sequential differential cycles and final exact oracle as one working allowance, not five concurrent full copies. Accumulation from delayed cleanup remains unmeasured. |
| Artifacts | 2 GB | 2 GB | 2 GB | Retained allowance for telemetry and reports. The runner removes the PostgreSQL data directory before final artifact compression, so the compression peak does not overlap the database files. |

The estimates use one staging copy during Phase 3.5, two copies during cutover,
and one published change buffer during downstream/oracle work. The stage is
dropped in the cutover transaction; after commit, the published buffer remains
until downstream refresh consumes it. Cutover copies existing signed rows
one-for-one and does not increase logical image count. The old live heap becomes
retired after cutover; it is already one of the two heaps in the 67.376 GB
baseline, so delayed reader cleanup does not add a third heap. Oracle relations
are built after cutover, while the published buffer and oracle temporary work
can overlap. The five downstream cycles are sequential, but their aggregate
storage and retained WAL have not been measured at 25M scale.

On abort, transaction rollback and private-relation cleanup prevent publication,
but they do not instantly reclaim bytes while a statement/backend/container is
still alive. Open readers can delay old-relation retirement. Temporary files
last until their statement or session ends; WAL remains until checkpoints and
retention conditions permit recycling. The model counts the old live storage
once and includes temp/WAL allowances, but its delayed-cleanup behavior is not
a measured full-scale bound.

#### WAL, filesystem, and watchdog limits

The captured PostgreSQL settings were `wal_level=logical`,
`max_wal_size=4096MB`, `min_wal_size=80MB`, `wal_keep_size=0`,
`archive_mode=off`, `checkpoint_timeout=300s`,
`checkpoint_completion_target=0.9`, and `max_slot_wal_keep_size=-1`. The active
replication-slot count was not captured. `max_wal_size` is a soft limit, and
`max_slot_wal_keep_size=-1` permits an active slot to retain WAL without a
configured limit ([WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html),
[replication settings](https://www.postgresql.org/docs/18/runtime-config-replication.html)).
The failed attempt did not record the slot count. The qualification preflight
now fails unless there are zero replication slots, `wal_keep_size=0`, archive
mode is off, and neither an archive command nor archive library is configured.
It records `max_slot_wal_keep_size`; the historical `-1` value is unbounded but
is harmless only while the slot count is zero. It also checks the observed
`max_wal_size`, `min_wal_size`, and checkpoint settings. `max_wal_size=4GB`
remains a soft checkpoint target, not a hard disk cap. Do not treat 45 GB of
cumulative WAL as 45 GB of simultaneous disk use.

The runner's PostgreSQL data directory is bind-mounted from a host temp path;
the host sampler calls `shutil.disk_usage(data_dir)` every two seconds. That
host filesystem contains `PGDATA`, `pg_wal`, and PostgreSQL temp files. Docker
images, container writable layers, volumes, and engine metadata live under
Docker Desktop's Linux VM disk image and are not measured as free capacity by
the host-path sampler. Docker Desktop reports the VM disk image's actual use
and maximum separately ([Docker Desktop for Mac storage](https://docs.docker.com/desktop/troubleshoot-and-support/faqs/macfaqs/)).
The new preflight samples the VM root filesystem with `df` inside the empty
PostgreSQL container and captures the host backing image's logical and
allocated size when Docker Desktop exposes `Docker.raw`. It also records the
non-verbose `docker system df` summary. No Docker volumes or caches were
removed for this review.

The previous runner used a 2-second sample and 25-second stale limit, then
SIGINT with a 240-second wait, SIGTERM for 30 seconds, and Docker cleanup that
could add another 30 seconds. That remains the ordinary cancellation path. The
largest observed two-second host growth was 489,295,872 bytes in 2.003 seconds
(about 244 MB/s); its 73.275 GB projection over 300 seconds is historical
arithmetic, not a guaranteed write-rate ceiling.

#### Contingency and decision

The explicit uncertainty contingency is 10% above each modeled peak, followed
by the exact protected reserve of 31,625,000,000 bytes (31.625 GB / 29.45
GiB). The adverse arithmetic gate including a sample-derived cancellation
runway is 431,737,602,859 bytes (431.738 GB / 402.09 GiB):
`297,124,946,133 * 1.10 + 31,625,000,000 + 73,275,162,112`.
Rounded up, that conditional model would require 432,000,000,000 bytes
(432 GB / 402.33 GiB) initially free. Its stop-runway term assumes the past
maximum disk-growth rate persists for 300 seconds; that assumption is not a
hard bound, so 432 GB is a review scenario, not an approved or defensible
replacement gate.

At the stated 349 GiB (374,735,896,576 bytes / 374.736 GB), subtracting the
reserve and 10% contingency allows about 311,918,996,887 bytes (311.919 GB)
of estimated peak growth before any cancellation runway. The adverse modeled
peak is 297.125 GB, leaving only about 14.794 GB of that allowance. Including
the sample-derived stop runway raises the conditional requirement to
431.738 GB, about 57.002 GB above the stated space. The current host `df`
reading was 389,120,000,000 bytes (389.12 GB / 362.40 GiB) free, below both
the current 500 GB gate and the conditional adverse gate. A later read-only
measurement is recorded below. The large-diff qualification preflight has not
been run.

**Recommendation:** retain the existing exact 500,000,000,000-byte initial
free-space gate (500 GB / 465.66 GiB) and the 31,625,000,000-byte protected
reserve. Do not run the next preflight or qualification yet. The phase model
shows where the old sum double-counted mutually exclusive phases, but the
adverse stage, oracle, downstream, WAL-retention, Docker-VM, and cancellation
allowances remain unvalidated. Reconsider the threshold only after the VM disk
capacity and slot state are observable, an earlier soft-stop is tested, and a
successful bounded staging/cutover/oracle run supplies phase-specific peaks.
The 20K-row EXPLAIN evidence removes sort/window operations on the narrow path;
dense matching reads more shared blocks, and zero temp I/O at 20K does not bound
25M temp usage. Preserve the exact oracle and all five downstream cycles.

### Disk safety and gate reassessment (2026-12-10; proposal only)

The coordinator now separates the protected reserve from an early soft stop.
The protected reserve remains exactly **31,625,000,000 bytes**. For the 25M
arm, the soft-stop threshold is **131,625,000,000 bytes**: the protected reserve
plus a separate **100,000,000,000-byte** operating buffer. Host-path samples are
taken every 2 seconds; the Docker VM root is sampled asynchronously on a
10-second start-to-start cadence so a slow Docker CLI query cannot block host
sampling. Missing, invalid, future-dated, or stale telemetry fails closed.
Host samples older than 10 seconds and Docker VM telemetry missing or stale for
20 seconds are treated as unreliable. Both
storage boundaries use the same soft-stop and protected-reserve thresholds.

The disk emergency path targets only containers whose
`pg_trickle.qualification_id` label exactly matches the active attempt. It sends
Docker `stop` with a 2-second grace period, verifies state, and escalates to
`docker kill` if needed. It then sends SIGINT, SIGTERM, and SIGKILL to the
runner's owned process group with short waits. The configured worst case for
Docker CLI timeouts is 21 seconds (list 4, inspect label 4, stop 4, inspect
state 3, kill 3, verify state 3); runner SIGINT/SIGTERM/SIGKILL waits add 15
seconds. A Docker VM telemetry startup/stale stop at 20 seconds plus the
coordinator's 2-second poll gives a nominal total of 58 seconds when the
daemon, kernel, and filesystem respond within their command and sampling
bounds. This is conditional, not a guarantee under uninterruptible I/O or a
stalled Docker daemon. A real labeled read-only container stopped and was
verified in 2.136 seconds. The hung-child escalation test took about 5.05
seconds with Docker stop mocked; it proves runner process escalation, not
PostgreSQL cancellation. Host PGDATA is retained unless Docker confirms the
owned container is gone. Database failures remain the primary attempt outcome;
disk-watchdog reasons are recorded separately. The 100 GB buffer is a planning
cushion, not a guaranteed maximum post-trigger write volume. Artifact
finalization occurs after writes stop and has checksum/compression test
coverage.

The read-only Docker inspection showed 16,787,615,744 bytes of VM memory and 10
CPUs. A one-shot 64 MiB read-only container measured 920,426,311,680 bytes free
of 977,896,124,416 on the Docker VM root. The sparse `Docker.raw` image had
994,662,416,384 logical bytes and 9,843,032,064 allocated bytes.
`docker system df` reported 3.165 GB of images, no containers or local volumes,
and 2.47 GB of build cache. An earlier inventory reported 105.7 GB of local
volumes; that historical reading is preserved, but the current inventory shows
zero and this task did not remove volumes. The latest host filesystem
(`/dev/disk3s1`) reading after the Rust test build was **488,591,376,384 bytes
free** (488.591 GB / 455.04 GiB). After removing only this scratch checkout's
6.2 GiB generated Cargo build cache, the latest read was 495,042,641,920 bytes
free (495.043 GB / 461.04 GiB), still below the gate. The earlier
495,941,578,752-byte reading (495.942 GB) was before that build. PostgreSQL
bind data, host artifacts, and Docker.raw growth ultimately compete for this
host space. The VM root had more than 500 GB available, so the
host filesystem remained the binding capacity boundary. No evidence or Docker
resources were removed.

Applying the 10% uncertainty contingency to each phase-model peak, then adding
the exact reserve and 100 GB soft-stop buffer, gives these planning thresholds:

| Scenario | Modeled peak | 10% contingency included | Reserve plus buffer | Calculated initial free space |
|---|---:|---:|---:|---:|
| Expected | 169,758,323,037 B | 186,734,155,341 B | 131,625,000,000 B | 318,359,155,341 B (318.359 GB / 296.50 GiB) |
| Conservative | 266,341,176,997 B | 292,975,294,697 B | 131,625,000,000 B | 424,600,294,697 B (424.600 GB / 395.44 GiB) |
| Adverse | 297,124,946,133 B | 326,837,440,747 B | 131,625,000,000 B | 458,462,440,747 B (458.462 GB / 426.98 GiB) |

The adverse figure is an arithmetic candidate, not a justified replacement
gate: the full-scale stage, cutover, downstream cycles, and exact oracle have
never completed, and a 60-second process-stop target cannot bound disk writes
while the OS or Docker daemon is unresponsive. Keep the enforced initial gate
at **500,000,000,000 bytes** on both the host filesystem and Docker VM until
those uncertainties have measured bounds and the owner approves a change. The
latest host reading is **4,957,358,080 bytes (4.957 GB / 4.62 GiB) below**
the active gate, although it is 36.580 GB above the adverse arithmetic
candidate. The earlier 389.12 GB reading is
110.88 GB below the active gate and 69.343 GB below that candidate. The 349 GiB
point (374,735,896,576 bytes) is 125.264 GB below the active gate and 83.727 GB
below the candidate. Neither earlier reading was sufficient, and the latest
reading still fails the active gate. The large-diff preflight and every
qualification arm remain blocked.

Focused tests validate the WAL-profile predicate against expected settings and
reject configured slots or archiving. A tiny PostgreSQL 18 runtime fixture was
attempted, but Docker `exec` readiness/profile calls hit the 5-second command
timeout and the connection reported administrative termination before WAL
values could be validated. This does not establish candidate-image WAL
behavior; the next separately approved preflight must verify those settings.
No replication slot was removed, and no large-diff preflight was run.

### Bounded Phase 3.5 performance evidence

`test_shadow_diff_bounded_explain_compare_wide_unique_row_ids` uses deterministic
20K-row, 61-user-column nullable fixtures at 1%, 25%, and 100% changed rows. It
runs the occurrence-window SQL and unique-row-ID narrow-pair SQL on identical
old/new tables, captures `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`, and compares
the signed output multisets. The test records execution time, plan node types,
sort/window operations, plan width, shared buffers, temp blocks, and staged
output rows. These results show local plan differences only; they do not prove
25M performance. Dense cases remain because wide tuple fetches can erase the
narrow-path gains. Keep the implementation if bounded measurements show the
expected lower intermediate width without a dense-case regression; do not make
speculative plan changes without evidence.

### Source-writer availability evidence

Owner decision (2026-12-09): apply #1561's existing thresholds to source-writer
blocking attributable to the Shadow FULL refresh strategy: under 100 ms in
Phase 1 (`SNAPSHOT_FENCING`) and zero waits in Phases 2–4 (`BUILDING`,
`INDEXING`, `CATCHING_UP`, `STAGING_DIFF`, and `CUTOVER`). The harness requires
an exact match between the blocker PID and the active shadow build's registered
worker or helper PID before calling a wait refresh-attributable. Proven
writer-to-writer relation-extension and relation-lock waits are measured and
reported as ordinary workload contention, separately from that strategy
threshold. This does not change the workload, reader gates, or correctness
requirements.

Unmatched background-worker candidates, mixed blockers, missing blocker
identity, and waits with no phase attribution are reported as `INCONCLUSIVE`;
they are not converted to zero refresh blocking. Known violations remain
`FAIL`. The report preserves phase, waiter PID, blocker PIDs and identities,
relation, lock mode, and the lock-kind categories relation extension,
relation-level, snapshot-fencing candidate, and other. Server-log parsing also
retains wait mode, target, duration, waiter and holder PIDs, and app identity.
Ordinary writer-to-writer contention remains visible in its own count and
duration summary and in the raw records.

Historical results are immutable. The earlier broad gate recorded 8 waits with
an 88.294 ms maximum in its summary; raw-log parsing recorded 6 waits with a
56.081 ms maximum, including writer-to-writer `ExclusiveLock` waits for
relation extension on `erp_sales_a`. Those attempts remain failed under the
gate then in force. The raw records identify writer-to-writer contention; they
do not establish shadow-refresh causality, and the summary/log count and maximum
discrepancy remains unresolved. This owner decision does not retroactively
reclassify them.
Short waits can fall between 100 ms samples and below the 50 ms server-log
threshold, so retain and report both sampled and PostgreSQL log evidence.

### Portable evidence and credentials

The runner generates an ephemeral PostgreSQL test password per process, passes
it through the child environment rather than command arguments, removes
container environment variables from inspection metadata, and redacts
credential-like settings and connection strings from `pg-settings.json`.
Malformed Docker-info output is discarded instead of copied raw. The old fixed
test-container password was local test-only material; the prior push was
rejected and no remote publication was made. No production credential scope is
indicated, so production credential rotation is not warranted from current
evidence. Retire any old disposable test container through its normal cleanup.

The portable evidence manifest was checked before editing: its 16 listed files
had valid checksums and gzip streams, and the credential-pattern scan found no
matches. The 56-entry raw local manifest had 55 matching checksums and valid
gzip streams; its one mismatch was the mutable
`plans/PLAN_FULL_REFRESH_AVAILABILITY.md`. A credential-pattern scan did find
test-only material in raw local hardware/runner artifacts; those artifacts
remain local and were not included in the portable manifest. The prior push
was rejected and no remote publication occurred. No production credential
scope is indicated, so rotation is not warranted from the evidence reviewed.
Do not modify or publish the raw bundle as part of preparation. Re-run checksum
and secret scans on any new portable subset before publication.

### Prepared 25M execution order

Before each arm, verify no `ffavail-1561` container or other qualification job
is active, run `--self-check`, bind the candidate source diff and image ID, and
verify the data volume has the early disk reserve. Before starting PostgreSQL,
the large-diff runner requires 500 GB free before setup, plus the unchanged
31.625 GB reserve during the run for 2.5x the largest silver size accepted by
the 11 GB ±15% scale gate. It starts host-disk sampling before the initial 25M load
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

For the 25M signed-image profile, build from the committed candidate through
the existing package-provenance path. The package verifier binds the extension
payload to the expected commit before assembling the E2E image. Only after that
build succeeds, resolve the immutable local image ID and use it for both
commands:

```sh
scripts/run_light_e2e_tests.sh --package-in-builder --package-only
tests/build_e2e_image.sh --from-package target/light-e2e/pg_trickle-pg18 \
  --expected-commit "$(git rev-parse HEAD)"
IMAGE_ID=$(docker image inspect pg_trickle_e2e:latest --format '{{.Id}}')
```

The exact empty-PostgreSQL preflight opts into the profile and records whether
the image reports 20 rounds, the exact 25M diff cap and 16 GiB pin limit, at
least 10 GiB Docker VM memory, more than 8 GiB `MemAvailable` after PostgreSQL,
the unchanged 10-CPU/8-GiB/2-GiB container caps, and at least 500 GB initial
free disk. This command creates no dataset and starts no qualification arm:

```sh
python3 benchmarks/full-refresh-availability/qualify-25m-1612.py \
  --preflight-only --large-diff-profile --image "$IMAGE_ID"
```

After separate owner authorization for a full-scale attempt, the proposed
single-arm command is:

```sh
python3 benchmarks/full-refresh-availability/qualify-25m-1612.py \
  --single-insert-shadow --large-diff-profile --image "$IMAGE_ID" \
  --qualification-id phase35-20261209-retry01
```

It runs one insert-shadow arm with `shadow_required`, the existing seed and
1,000-row batch, maximum 20 progressing catch-up rounds, the exact 16 GiB pin
limit, a maximum 7,200-second build, existing no-progress and cutover limits,
and the existing 12-hour coordinator deadline. It performs the exact
frontier-aligned oracle and five downstream differential cycles. It has no
automatic retry or subsequent arm. The coordinator repeats the immutable-image
and resource preflight, saves its result, and checks host workloads immediately
before starting the arm. Do not use the consumed memory override. The 25M cap
is fail-closed; if a future authorized attempt exceeds it, stop without
increasing the cap.

Use a fresh `--qualification-id` for each separately authorized attempt so the
prior incomplete attempt and consumed budget remain unchanged. These commands
are prepared only; neither the preflight nor the qualification is run as part
of this preparation.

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

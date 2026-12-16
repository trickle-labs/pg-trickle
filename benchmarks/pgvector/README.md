# Filtered pgvector workload

The end-to-end revision-safe RAG comparison is documented in
[LIVE_RAG.md](LIVE_RAG.md).

### Long-running centroid drift

The `centroid-drift` job in the manually dispatched E2E Benchmarks workflow runs 2,000 seeded
mutation and refresh calls against a development image with pgvector 1.0.0.
It compares every group to native `avg(vector)` after each call and records
the largest component error and fraction of the absolute-plus-relative
tolerance at 100-call checkpoints. The run includes updates, deletes, NULL
transitions and group moves; it uses three dimensions and does not qualify
large dimensions, concurrent workloads, crash recovery or release artifacts.
The uploaded results identify the image and its extension files.

To run it locally after building the version-specific image:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e_pgvector:1.0.0 PGVECTOR_EXPECTED_VERSION=1.0.0 \
  ./scripts/run_e2e_tests.sh --retries 0 --test e2e_pgvector_tests \
  --run-ignored ignored-only --no-capture \
  -E 'test(test_centroid_long_running_drift_matches_native_avg)'
```

Use `test_centroid_high_dimensional_drift_matches_native_avg` in the same
command to run the 1,536-dimensional variant. It uses the same seed and a
small corpus, so it does not establish a general numerical operating envelope.

### Exploratory paired RAG probe

The manual `e2e-benchmarks.yml` workflow accepts either
`exploratory-rag-pair|HARNESS_SHA|BASELINE_SHA|CANDIDATE_SHA|PGVECTOR|ROWS|DIMENSIONS`
for one coordinate or `exploratory-rag-matrix|HARNESS_SHA|BASELINE_SHA|CANDIDATE_SHA`
for all 12 combinations of supported version, row count, and dimension in its
existing `job` input. It builds two clean pinned source checkouts,
verifies their packages and images, and records one serial coordinate in
baseline/candidate/candidate/baseline order for one supported version, row
count, and dimension. It builds one package per revision and records each of
the four measurements in a separate directory. The harness SHA must match the
dispatched workflow revision. Each attempt uploads separate logs, measurements,
attestations, and packages when the runner reaches artifact collection;
cancellation or host loss can prevent upload.

This path is an integration probe, not release qualification or the complete
paired matrix. Each approach now has six correlated samples across the two
visits to each revision, which is not enough for robust tail estimates. It
checks for running containers, but cannot establish host idleness. The locally built
intermediate image uses a unique tag checked before and after the vector build;
layer ancestry and inherited runtime configuration are also checked. Those
observations cannot rule out a transient tag change between checks.

### Exact-package centroid cost matrix

Exploratory paired runs may set `PGT_CENTROID_POST_RESTART_ATTEST=1` together
with `PGT_RELEASE_ATTESTATION_PATH` and `PGT_EXTENSION_DIR` to verify the
installed payload after each measured cold-cache sample commits. The check is
outside the measured refresh and before the next cache reset. For each sample
that reaches this check, it requires the same container and a postmaster start
time later than that container's previous successful payload observation. It
records a failed comparison before rejecting the case. A sample that fails or
is interrupted before commit has no post-sample attestation; retain its logs
and do not treat it as attested. Set `PGT_RELEASE_EXPECTED_IMAGE_ID` to the
full `sha256:` image ID to check and record the running container image at
each observation. This requires the full container ID and keeps image identity
consistent across restart observations. The check does not by itself bind an
image to a source build or orchestrate the paired matrix. Retain its
observations with the attempt evidence.

`scripts/run_exploratory_centroid_pair.py` runs one version/dimension shard on
a disposable hosted Linux x86-64 runner. It builds both packages from clean,
pinned source checkouts with the same recorded toolchain and packages each
into an explicitly exploratory archive; both are overlaid into one common
image. Builds use a fresh Cargo home, discard inherited compiler overrides,
reject ancestor Cargo configuration and require matching source Cargo config
hashes. The fresh homes may need network access to download build dependencies.
The shard executes all six
rewrite/mode combinations in baseline, candidate, candidate, baseline order,
with 20 measured rounds per group and strategy in each repetition. Six shards
cover both supported pgvector versions and all three dimensions. Failed first
attempts and unexecuted repetitions remain in the new output directory. Use
`--help` for inputs. The runner checks for active containers but cannot prove
host-wide idleness; inspect runner conditions and the retained raw data before
interpreting results. This is exploratory evidence, not release qualification.

After retaining all six shard directories, run
`python3 scripts/check_exploratory_centroid_matrix.py <shard1> <shard2> <shard3> <shard4> <shard5> <shard6>`
to check the complete matrix and its raw evidence. The directories must retain
their original internal layout, though they can be moved together or separately.
The check reports independently built package digests; it cannot establish host
idleness or whether an earlier attempt failed. Keep that history separately.
On interruption the runner attempts to terminate its process group and remove
only containers with its unique test-run label. A hard kill, runner loss, or
Docker cleanup failure can leave incomplete evidence or resources; inspect the
retained status and runner before attempting another run. No command aggregates
the six shards or determines whether the full matrix is complete.

The `centroid-cost-matrix` v0.109.0 qualification suite runs the filtered
workload against the candidate package copied into the PostgreSQL test image.
It covers 5,000 rows at 384, 768 and 1,536 dimensions, with small, medium, large
and skewed group distributions. For one-row and 2,500-row changes it discards
three warmup rounds and retains 20 measured refreshes per strategy and group
shape in three modes: explicitly warmed pages, cold PostgreSQL and Linux host
page caches, and warmed pages with a controlled source writer. Cold samples
stop PostgreSQL, clear host page caches, and start the isolated container; this
mode runs only on the disposable Linux GitHub Actions runner. The writer case
toggles an unprojected source key while refresh runs, preserving centroid
values. It samples writer lock waits at 1 ms intervals and holds the writer
transaction open for at least 10 ms. This is a controlled single-writer overlap
case, not sustained writer throughput.

The JSON reports p50/p95/p99 refresh, writer transaction, and lock-wait timings,
shared buffer counts, source tuple visits, WAL, stream storage and logical
auxiliary-state bytes.
Docker samples retain CPU and memory observations, and cold-cache reset time is
reported separately. These are single-runner synthetic measurements; they do
not establish natural rebase frequency or a general operating envelope, so the
automatic selector remains experimental and opt-in.

Run each qualification attempt in a fresh, isolated checkout or worktree.
Changing only the output directory does not relocate every contract-defined
measurement or raw file, and concurrent runs in one workspace can share paths.
Retain the whole attempt, including partial output. An abrupt termination can
leave a measurement marked as running; inspect its retained logs before retrying.

### Controlled distance-subscription measurements

The opt-in subscription workload accepts comma-separated `PGVECTOR_SUB_ROWS`
(1–1,000,000) and `PGVECTOR_SUB_COUNTS` (0–1,000), plus
`PGVECTOR_SUB_DIM` (2–1,536) and `PGVECTOR_SUB_ROUNDS` (1–100).
`PGVECTOR_SUB_PIVOTS` selects 1–1,000 distinct nearby pivot vectors (default 1);
all remain on the same side of each measured threshold transition.
`PGVECTOR_SUB_STATISTICS=both` runs separate unanalyzed and analyzed streams;
the harness disables autovacuum on each and rejects an unanalyzed control if
statistics were already collected. `PGVECTOR_SUB_FORCE_EXPLICIT=1` adds the
same no-op row trigger to every stream, including the zero-subscription
control, and requires the recorded merge path to be `explicit_dml` throughout.
Trigger overhead is part of every control measurement, so these timings do not
represent trigger-free production workloads. User triggers also disable the
bounded distance snapshot, so subscribed cases take a full stream snapshot and
scan the stream during evaluation. The report records the observed snapshot
kind and row count; run without the trigger to investigate the bounded path.

For a bounded control run on a packaged candidate image:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e_pgvector:1.0.0 \
PGVECTOR_SUB_ROWS=1000,10000 PGVECTOR_SUB_COUNTS=0,1,10 \
PGVECTOR_SUB_DIM=384 PGVECTOR_SUB_STATISTICS=both PGVECTOR_SUB_FORCE_EXPLICIT=1 \
PGVECTOR_SUB_PLAN_LOG=subscription-postgres.log \
  ./scripts/run_e2e_tests.sh --retries 0 --test e2e_bench_tests \
  --run-ignored ignored-only --no-capture \
  -E 'test(test_pgvector_subscription_scaling_workload)'
```

The report separates refresh, commit, and post-commit listener wait; listener
wait is not commit-to-delivery latency because delivery may begin earlier.
When `PGVECTOR_SUB_PLAN_LOG` is set, PostgreSQL `auto_explain` records nested
JSON plans with actual rows and buffers. START and END log markers identify each
case and refresh. The file combines Docker stdout and stderr; use timestamps
to interpret their ordering. Capture is also attempted when a test panics.
Instrumentation adds overhead, so compare timings separately from uninstrumented
runs. The scheduled job records its image ID and pg_trickle file hashes; these
identify the development image, not a published release artifact. The harness
does not yet measure controlled concurrent load, WAL, or CPU, and a run alone
does not establish a general scaling limit. Larger cases remain opt-in.

For supplemental repeated measurements, `scripts/run_subscription_supplement.py`
runs one isolated case with at least three warmups and 20 measured rounds. Its
`spread` layout generates up to 1,000 distinct pivots even at 384 dimensions and
uses both thresholds for each shared pivot when there are enough subscriptions.
The optional `--prove-batch` runs a separate instrumented companion and requires
the expected batch-success log between the matching backend's case markers.
Zero-subscription and single-predicate cases are controls and cannot prove batching.
This proof applies to the diagnostic companion, not independently to every timing
sample. The tool refuses to overwrite an existing evidence directory, verifies the
package and pgvector image, and records installed-package attestations, raw samples,
logs, host information and harness hashes. Docker statistics cover the whole
container run, including setup, oracle and cleanup, and do not isolate refresh CPU.
Sampling rejects other labeled benchmark containers, but cannot rule out other host
interference or substitute for a per-process profiler. The listener waits briefly
for extra events after each round; a finite wait cannot rule out later delivery.

```sh
python3 scripts/run_subscription_supplement.py \
  --output artifacts/subscriptions/candidate-384d-shared-attempt1 \
  --image pg_trickle_e2e_pgvector:candidate-1.0.0 \
  --package /path/to/verified/pg_trickle-pg18 --commit "$CANDIDATE_SHA" \
  --pgvector 1.0.0 --rows 10000 --subscriptions 100 --pivots 1 \
  --dimensions 384 --statistics analyzed --prove-batch
```

Use a new output directory for every attempt, including failures. Run the same
hashed harness on equivalent baseline and candidate packages in alternating order,
without competing workloads, and retain all attempts. Record and compare setup,
durability, image, server, workload and dependency identities; this single-case tool
does not orchestrate the full matrix or prove paired comparability by itself.

To run the complete paired supplement on a hosted runner, dispatch
`e2e-benchmarks.yml` with the job selector
`exploratory-subscription-pair|<HARNESS_SHA>|<BASELINE_SHA>|<CANDIDATE_SHA>`.
The harness SHA must be the dispatched workflow revision. The serial runner builds
both source packages with the same recorded toolchain, creates a package-matched
image for each package and pgvector version, and invokes the single-case CLI for
each pair. It runs 48 workload configurations on each of pgvector 0.8.7 and 1.0.0:
30 forced-explicit 384D cases across three row counts, both statistics settings
and five subscription counts; ten trigger-free analyzed 384D/768D cases at
100K rows; one additional trigger-free analyzed 384D case at 100K rows with ten
subscriptions and one shared pivot (paired with the existing ten-pivot case); two
trigger-free 10-subscription mutation cases; and five trigger-free analyzed 1536D
controls at 100K rows. Each side records three warmups and 20 measured rounds. Pair
order alternates which side runs first; the 60 configurations with at least two
predicates also run a separate batch-path diagnostic for each side.
The status manifest lists all 96 pairs before execution, records each side's order,
package/image identities and summaries, and retains completed and failed attempts.
That is 192 timing runs plus 120 diagnostic runs, or 312 selected E2E test runs.
This remains exploratory evidence, not release qualification. The workflow is
serial and has a six-hour job limit, so an interrupted run remains incomplete and
must not be interpreted as a full matrix.

The [v0.109.0 candidate measurements](results/2026-11-09-candidate-subscription-arm64/README.md)
compare the forced-trigger and bounded paths through 100,000 rows and 100
subscriptions, with representative nested plans and explicit limitations.

## Version conformance

The PR compatibility workflow packages pg_trickle for PostgreSQL 18 and
targets pgvector 0.8.7 (minimum supported version) and 1.0.0 from digest-pinned
upstream images. Versions 0.8.1 through 0.8.6 are retired from active
qualification; consult the
[pgvector changelog](https://github.com/pgvector/pgvector/blob/master/CHANGELOG.md)
for index, aggregate and security fixes. Historical 0.8.1 benchmark logs,
evidence-matrix tooling and measurement inputs remain available for
reproducibility, not as a support claim. The selected tests assert the installed
versions and exercise a bounded set of helper, index, aggregate, security, and
example paths. The 1.0.0 job also exercises an actual upgrade from 0.8.7.
Comparative 0.8.7 vs 1.0.0 performance, recall, centroid, subscription, and
maintenance measurements are recorded in the
[1.0.0 qualification report](results/2026-12-12-pgvector-1.0.0-qualification-amd64/README.md);
pgvector 1.0.0 is the recommended deployment version on PostgreSQL 18, subject
to passing exact-candidate release gates.

To build a matching image locally, run `just build-e2e-image` followed by
`./tests/build_e2e_pgvector_image.sh 1.0.0` (or `0.8.7`). Set
`PGS_E2E_IMAGE=pg_trickle_e2e_pgvector:1.0.0` and
`PGVECTOR_EXPECTED_VERSION=1.0.0` when running the cases in
`.github/workflows/pgvector-conformance.yml`.

## Workload measurements

This opt-in database benchmark runs against the packaged extension in a
Testcontainers PostgreSQL instance. It emits one `PGVECTOR_BENCHMARK_JSON=`
line containing raw observations; it does not impose universal latency or
recall thresholds. The scheduler is paused for each benchmark stream so the
workload controls its refreshes. The weekly E2E Benchmarks workflow runs dimensions 384,
768 and 1536 and uploads the JSON, complete output, commit, host CPU and Docker
version as artifacts.

```sh
just build-e2e-image
PGVECTOR_BENCH_DIM=384 PGVECTOR_BENCH_ROWS=1000 PGVECTOR_BENCH_SAMPLES=20 \
  ./scripts/run_e2e_tests.sh --retries 0 --test e2e_bench_tests \
    --run-ignored ignored-only --no-capture \
    -E 'test(test_pgvector_filtered_ann_workload)' | tee pgvector-bench.txt
```

Coordinates derive deterministically from `md5(id:dimension)`; ten evenly
sized tenants share the corpus. For HNSW and IVFFlat (10 lists), the test
measures sequential client-observed cosine top-10 queries on one tenant and
compares returned IDs to an exact scan with the same vector, filter and metric.
It forces ANN index eligibility and checks its `EXPLAIN ANALYZE` plan. It also
requires a sequential scan of the corpus for the exact baseline and records
both plans, buffer counts, index/corpus sizes, individual recalls and
latencies, and nearest-rank p50/p95/p99. The report includes server and
extension versions and the actual HNSW/IVFFlat search settings. ANN construction
can use randomness despite deterministic input; do not infer production
latency or recall from one run or treat forced eligibility as the default plan.

The refresh section measures a one-row vector update, a 10% vector update,
and a 10% delete on separate differential and full-refresh stream tables with
equivalent HNSW indexes. Both must match their complete defining query and the
recorded history must confirm the intended strategy. The differential refresh
always runs first, so shared cache and other ordering effects can bias the
comparison. WAL is measured between cluster-wide LSN reads, excludes the source
mutation and can include unrelated activity; refresh latencies include client
overhead. A plan is recorded for retrieval, not for the refresh internals.
The centroid baseline additionally compares one changed vector in roughly 100
small groups and two large groups across group-rescan, opt-in algebraic, and
FULL refresh. It records the selected strategy, affected group size, refresh
latency, cluster-wide WAL, stream storage, estimated logical auxiliary-state
bytes, and maximum component error against native AVG. Each refresh runs under
`EXPLAIN (ANALYZE, BUFFERS, WAL)`; its top-level counters include the call but
do not necessarily expose plans for statements executed through SPI. A separate
affected-group query illustrates a possible rescan. Same-transaction PostgreSQL
tuple counters record sequential returns and index fetches from the source during
each refresh, including repeated visits; they are not counts of distinct rows.
This is one observation per strategy in the order listed; EXPLAIN overhead and
cache order affect timings. The repeated comparison uses three excluded warmup
rounds, then rotates group and strategy order. Set `PGVECTOR_CENTROID_REWRITE_ROWS` to update
more rows per round, up to the surviving source rows less two fixed inputs.
It checks each selected strategy and all affected groups against native AVG
with an absolute bound of `1e-5` plus a relative bound of `1e-6`, rejects
missing components, and records each round's maximum absolute component error,
refresh time, WAL, tuple visits, storage and logical state bytes. Each refresh
uses `EXPLAIN (ANALYZE, BUFFERS, WAL)`. Set `PGVECTOR_CENTROID_SAMPLES` from
1 to 50 to change the number of rounds. Small samples cannot establish tail
latency.

For the algebraic variant, compare `actual_strategy`, `fallback_reason` and
`rebase` before interpreting a timing. Each changed vector contributes a
retraction and an insertion. Rewriting 2,500 rows in one group can therefore
exceed the 4,096-change limit. The workload accepts a successful change-limit
rebase, suppression of a consecutive change-limit rebase, and subsequent
unbound rescans of that same stream. Unexpected fallbacks fail the run.
The decision timings in `centroid_decision_timings_ms` include time spent on
rejected candidates. The `discarded` total overlaps the attempted stages.
The optional controlled writer holds one transaction open during refresh.
If the first call holds back its frontier, the workload refreshes again after
commit. The reported refresh time sums `first_refresh_ms` and `catchup_ms`,
excluding the intervening history probe. Buffer counts cover both calls.
This measures lock overlap and cannot establish sustained writer throughput.

The scheduled run also measures distance subscriptions separately with 1,000
and 10,000 rows and zero, one, or ten subscriptions. Five one-row changes per
case alternate across the threshold using 384-dimensional vectors. It runs
analyzed and unanalyzed controls, forces the same explicit-DML path with a
no-op row trigger, verifies the affected-row snapshot and differential strategy,
and records refresh, commit, listener-wait and same-transaction source and
stream tuple counters. The counters include repeated visits and are not distinct
row counts. A listener verifies each event after commit. The
[local report](results/2026-11-08-subscription-scaling-arm64/README.md) also
records an unanalysed control and its limitations.

A [recorded emulated run](results/2026-11-07-emulated/README.md) includes the
raw JSON for all three dimensions and documents its limitations.
The later [local centroid comparison](results/2026-11-07-centroid-arm64/README.md)
includes the experimental algebraic path and its raw observations.
The [source-read comparison](results/2026-11-08-source-reads-arm64/README.md)
adds same-transaction source tuple counters and larger affected groups.
The [repeated centroid comparison](results/2026-11-08-repeated-centroid-arm64/README.md)
records 20 rotated-order refreshes per group and strategy at each dimension.
The [rewrite comparison](results/2026-11-08-rewrite-centroid-arm64/README.md)
repeats 200-row updates and checks every affected group.
The [scheduler-isolated rewrite run](results/2026-11-08-paused-rewrite-arm64/README.md)
repeats that 384-dimensional workload with manually controlled refreshes.

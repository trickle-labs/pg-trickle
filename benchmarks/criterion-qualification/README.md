# Criterion release qualification

The release gate compares the current benchmark binaries with the most recent
published source version listed in the release contract. For v0.111.0, that
contract must list [published v0.110.0](https://github.com/trickle-labs/pg-trickle/releases/tag/v0.110.0);
`run_release_criterion.py` selects the greatest version in `source_versions`
and checks out its published tag.
Scheduled/manual CI comparisons use the same paired runner with the exact
baseline commit selected for that CI run. They retain their own evidence and
do not participate in release qualification.

**Approved policy for v0.111.0:** block only when the median of three paired
measurements exceeds both existing thresholds: more than 10% and at least
250 ns. A lone material pair below that median gate is retained as a
diagnostic warning. Missing, malformed, incomplete, mismatched, or otherwise
invalid evidence still blocks. Maintainer approval and its conditions are
recorded in issue #1783 and PR #1797. The policy becomes authoritative on
`main` when PR #1797 merges; no v0.111.0 release qualification is started by
this change.

## Measurement protocol

The runner builds the baseline and candidate in separate worktrees and Cargo
target directories on one native Linux/AMD64 host. It measures all selected
Criterion targets in three adjacent baseline/candidate pairs. A deterministic
SHA-256 seed derived from the workflow run ID and shard ID selects one of six
orders. Each order contains both pair orientations, with one side first in one
or two pairs. The exact seed and six-run order are recorded and recomputed by
the assembler. No measurement is selected or repeated based on its result.
Methodology validation and release Criterion shards run on Ubuntu 24.04.
Pull-request events run the fast comparator and evidence controls. The
expensive A/A and measured-regression methodology campaigns require an
explicit `workflow_dispatch`; the release workflow retains its mandatory
Criterion shards. Documentation-only PR updates therefore do not launch a
new benchmark campaign.

Each invocation uses the existing `BENCH_QUICK=1` settings: 100 samples, a
5-second measurement, and a 1-second warm-up. Builds are cached only within
their own worktree. Runs are never retried or selected based on their result.

Before each measurement, the built executable and its PostgreSQL stub library
are copied to one per-shard execution directory. Every side then uses the same
working directory, executable path, and preload-library path; only the binary
contents and their recorded build identities can differ. The build manifest
records the preload library's size and SHA-256 along with the benchmark
executables. This removes checkout-path differences from the measured process
while keeping baseline and candidate builds isolated. The two sides must have
matching preload-library hashes and sizes; a mismatch invalidates the A/B
comparison because it changes the benchmark harness.

For each benchmark, the comparison takes the median of the three paired
absolute deltas and the median of the three paired relative changes. The
existing gate remains a relative increase **greater than 10%** and an
absolute increase **at least 250 ns**. Both conditions must hold for the
median comparison to be a regression. If one individual pair meets both
conditions while the median does not, the comparison passes with a
`material_pair_outliers_below_median_gate` warning. Every pair remains in the
raw evidence and benchmark record. Missing, malformed, non-finite, incomplete,
or benchmark-inventory-mismatched measurements are **invalid** and block
qualification. Valid unfavorable samples are never excluded.

Candidate-only benchmark names are listed in the report. Every baseline
benchmark must appear in all candidate repetitions; dropping one invalidates
the comparison.

## Provenance and retained evidence

Each Criterion measurement records these top-level fields:

```json
{
  "status": "pass | regression | invalid_measurement",
  "execution_order_strategy": "seeded-balanced-pair-orientation-sha256-v2",
  "execution_order_seed": 123456789,
  "execution_order": ["baseline", "candidate", "candidate", "baseline", "baseline", "candidate"],
  "provenance": {
    "schema_version": 1,
    "baseline": {"release_version": "...", "ref": "...", "commit": "...", "builds": {}},
    "candidate": {"commit": "...", "builds": {}},
    "environment": {
      "runner": {}, "host": {}, "toolchain": {}, "build": {}, "workflow": {}
    }
  },
  "diagnostic_warnings": [],
  "raw_evidence": [{"path": "...", "size_bytes": 123, "sha256": "..."}]
}
```

The environment records the CPU model and available topology, architecture,
observable provider and runner class, OS/kernel, Python, Rust and Cargo
versions, Criterion version, Cargo profile configuration, flags, target
features, and Cargo lock/config digests. Each side's build record includes
the Criterion version, features, lock digest, and SHA-256 of every benchmark
executable.
The raw archive keeps every run's complete Criterion output and runner log.
Each structured sample also records its complete estimate map. The release
assembler checks the archive checksum, opens the archive without extracting it,
matches the sample metadata, estimate maps, environment, and build manifests to
the archived files, then recomputes the paired comparison before accepting the
shard. It requires exactly 100 samples, a 5-second measurement target, a
1-second warm-up, and the shared execution context; the three numeric settings
must be JSON integers. It also verifies the protocol, candidate identity,
build inventory, and native Linux/AMD64 execution identity.

The shared `provenance.baseline`, `provenance.candidate`,
`provenance.environment.workflow`, and `raw_evidence` fields are also the
identity and checksum fields for targeted recovery and publication-only
consumers. The release package digest remains recorded by the qualification
assembler alongside the benchmark build identities.

## Historical v0.110.0 evidence

The existing single-pass gate produced different benchmark failures on
successive runs:

| Run | Differential operators | Refresh | Compared |
|---|---:|---:|---:|
| [50693071903](https://github.com/trickle-labs/pg-trickle/actions/runs/50693071903) | 5 failures / 46 | 0 / 67 | 113 |
| [50712679908](https://github.com/trickle-labs/pg-trickle/actions/runs/50712679908) | 0 / 46 | 3 failures / 67 | 113 |
| [50746760657](https://github.com/trickle-labs/pg-trickle/actions/runs/50746760657) | 0 / 46 | 0 / 67 | 113 |
| [50874873675](https://github.com/trickle-labs/pg-trickle/actions/runs/50874873675) | 0 / 46 | 0 / 67 | 113 |

The retained reports use the same v0.109.0 baseline tag. Recalculating the
median change in baseline estimates across each successive pair of reports
gives:

| Earlier → later run | Differential-operator baseline | Refresh baseline |
|---|---:|---:|
| 50693071903 → 50712679908 | +58.80% | −21.67% |
| 50712679908 → 50746760657 | +10.94% | +46.96% |
| 50746760657 → 50874873675 | −0.56% | +0.14% |

Each percentage is the median across benchmark labels of
`later baseline_ns / earlier baseline_ns - 1`. The old artifacts identified
only the `ubuntu-latest` runner label and runner instance, not CPU model,
topology, toolchain, or image version, so these differences cannot be
attributed to a specific hardware or software change. The original reports
and artifacts are unchanged. The v0.110.0 tracker separately records a
23–24% baseline shift in its P5 slice.

## Validation and operating cost

The [first full A/A matrix](https://github.com/trickle-labs/pg-trickle/actions/runs/51119576732)
ran all four target/class combinations on the same source commit
`5f47d14fb19700e1449bfdd689da2de8a0ae0c9f`. Each side was built in an
independent worktree; all four reports verify identical binary manifests and
hashes. The workflow head was `58fa06b9dc34a604953f9f826909af64c67d9362`.
This run preceded `main` advancing to `2bc90fc1`; it is preserved as
diagnostic evidence and must not be treated as the integrated candidate's A/A
qualification. The later final-base matrix is documented below.

| Runner / observed CPU | Target | Result | Benchmark outcomes | Absolute paired change median / p95 / max | Material pairs | Job time |
|---|---|---|---:|---:|---:|---:|
| Ubuntu 22.04 / Azure, AMD EPYC 9V45 / image `20261213.390.1` | `diff_operators` | Inconclusive | 42 pass, 4 inconclusive | 2.20% / 8.77% / 22.85% | 4 | 55m59s |
| Ubuntu 22.04 / Azure, Intel Xeon Platinum 8573C / image `20261213.390.1` | `refresh_bench` | Pass | 67 pass | 0.44% / 3.92% / 10.41% | 0 | 87m13s |
| Ubuntu 24.04 / Azure, AMD EPYC 7763 / image `20261129.29.1` | `diff_operators` | Pass | 46 pass | 1.50% / 5.70% / 16.35% | 0 | 63m35s |
| Ubuntu 24.04 / Azure, AMD EPYC 7763 / image `20261129.29.1` | `refresh_bench` | Inconclusive | 66 pass, 1 inconclusive | 0.53% / 8.91% / 85.38% | 1 | 84m31s |

All four were native Linux/AMD64 with four logical CPUs and two available
physical cores. They recorded Python 3.12.16, Rust/Cargo 1.100.1, Criterion
0.5.1, and the `bench` profile; full kernel, topology, feature, flag, and
manifest details are in each retained `environment.json` and report artifact.

The p95 is the nearest-rank percentile across all paired benchmark
observations. The pre-base same-source runs produced **zero regression
classifications**. Four differential pairs and one refresh pair crossed both
thresholds once, while their three-pair medians did not; those benchmarks are
inconclusive and continue to block qualification. The refresh outlier is
`frontier_json/deserialize/10`; the four differential outliers are
`diff_aggregate/count_star_1group`, `diff_aggregate/sum_count_avg_2groups`,
`diff_scan/10cols`, and `diff_scan/20cols`. The percentage-only maxima remain
visible in the reports; the unchanged 250 ns floor prevents percentage-only
noise from becoming a regression.

The historical v0.110.0 baseline-estimate shifts above were between reports
on changing runner environments; these A/A figures are within-run paired
changes and are not a like-for-like statistic. The paired medians here are
0.44–2.20%, but this first matrix does **not** establish that
the false qualification-block rate is solved: two of four jobs are still
inconclusive, so the methodology workflow finished with a blocking result.
Runner labels also do not identify one machine. The current
Ubuntu 22.04 jobs saw two CPU models; earlier Ubuntu 24.04 diagnostic runs
saw Intel Xeon 8370C on Azure and Xeon 6975P-C on EC2.

The next matrix ran after the branch had incorporated base `2bc90fc1` and
checked out synthetic merge commit `06ca282a` from PR head
`48dc612b`. `main` later advanced again, so this is diagnostic evidence, not
the final integrated-base run.

| Runner / observed CPU | Target | Result | Benchmark outcomes | Absolute paired change median / p95 / max | Material pairs | Job time |
|---|---|---|---:|---:|---:|---:|
| Ubuntu 22.04 / Azure, AMD EPYC 7763 | `diff_operators` | Pass | 46 pass | 1.22% / 3.47% / 8.23% | 0 | 65m42s |
| Ubuntu 22.04 / Azure, AMD EPYC 9V45 | `refresh_bench` | Pass | 67 pass | 2.95% / 7.51% / 22.11% | 0 | 76m52s |
| Ubuntu 24.04 / Azure, Intel Xeon Platinum 8573C | `diff_operators` | Pass | 46 pass | 0.81% / 3.45% / 7.72% | 0 | 63m01s |
| Ubuntu 24.04 / Azure, Intel Xeon 6975P-C | `refresh_bench` | Pass | 67 pass | 0.52% / 4.55% / 8.38% | 0 | 78m35s |

All four jobs reported no material pairs and no inconclusive benchmarks. Each
used native Linux/AMD64, four available logical CPUs, and two available
physical cores. The absolute paired-change p95 is the nearest-rank percentile
across all baseline/candidate pairs. The four jobs consumed 284m10s of hosted
runner time over 78m35s of wall time. Their complete machine-readable reports
and raw Criterion archives are retained in [run 51141861642](https://github.com/trickle-labs/pg-trickle/actions/runs/51141861642).

The final-base matrix [51163678338](https://github.com/trickle-labs/pg-trickle/actions/runs/51163678338)
ran on merge commit `ff778923cfdbba50abfb2c685b195a46c8c03712` from PR head
`a2349efb22b073ea2af6cbd054f66c81bfddf048` and base
`f862a40906145456b1b77b7519ef2bfb90e63150`. Each shard verified identical
baseline and candidate benchmark executable hashes.

| Runner / observed CPU / image | Target | Result | Benchmark outcomes | Absolute paired change median / p95 / max | Material pairs | Job time |
|---|---|---|---:|---:|---:|---:|
| Ubuntu 22.04 / AMD EPYC 9V45 / `20261213.390.1` | `diff_operators` | Regression + inconclusive | 44 pass, 1 regression, 1 inconclusive | 2.09% / 7.97% / 18.88% | 4 | 56m38s |
| Ubuntu 22.04 / AMD EPYC 9V45 / `20261213.390.1` | `refresh_bench` | Pass | 67 pass | 1.84% / 7.65% / 23.53% | 0 | 78m18s |
| Ubuntu 24.04 / AMD EPYC 9V45 / `20261129.29.1` | `diff_operators` | Pass | 46 pass | 1.53% / 6.81% / 10.40% | 0 | 56m39s |
| Ubuntu 24.04 / AMD EPYC 9V74 / `20261129.29.1` | `refresh_bench` | Pass | 67 pass | 0.64% / 6.53% / 67.92% | 0 | 78m28s |

The Ubuntu 22.04 differential result is a false regression control: the
identical binary hashes produced baseline/candidate medians of 2,948.08 ns and
3,398.79 ns. All three pairs crossed both unchanged gates (+14.43% / +425 ns,
+11.10% / +339 ns, and +18.88% / +546 ns). `diff_scan/10cols` also had one
material pair; its aggregate is inconclusive and blocks qualification. This
matrix failed, so the paired protocol has **not** demonstrated the required
reduction in false performance failures. The 10% and 250 ns policy is
unchanged, and neither regression nor inconclusive evidence is accepted as a
pass.

The four A/A shards used 270m03s of hosted runner time over 78m54s from the
first A/A start to the last completion. The full workflow, including controls,
used 284m58s of job time over 85m58s. All raw reports and Criterion archives
are retained for 90 days.

The next pre-path-normalization matrix [51184464264](https://github.com/trickle-labs/pg-trickle/actions/runs/51184464264)
ran on synthetic merge commit `9a11a2b9f95bec427de8d0121f43b9365eb74b95`
from PR head `f2907954b4f319fe4bb6c669b7a5df0af7537935` and base
`f862a40906145456b1b77b7519ef2bfb90e63150`. It still launched baseline and
candidate binaries from their separate source worktrees. The result retained
the same single-pair inconclusive seen in earlier A/A work; the other three
shards passed.

| Runner / observed CPU / image | Target | Result | Benchmark outcomes | Absolute paired change median / p95 / max | Material pairs | Job time |
|---|---|---|---:|---:|---:|---:|
| Ubuntu 22.04 / Intel Xeon Platinum 8573C / `20261213.390.1` | `diff_operators` | Inconclusive | 45 pass, 1 inconclusive | 1.20% / 5.14% / 12.37% | 1 | 65m20s |
| Ubuntu 22.04 / AMD EPYC 9V74 / `20261213.390.1` | `refresh_bench` | Pass | 67 pass | 0.62% / 6.63% / 20.60% | 0 | 80m07s |
| Ubuntu 24.04 / Intel Xeon Platinum 8573C / `20261129.29.1` | `diff_operators` | Pass | 46 pass | 0.97% / 3.69% / 8.06% | 0 | 63m09s |
| Ubuntu 24.04 / Intel Xeon 6975P-C / `20261129.29.1` | `refresh_bench` | Pass | 67 pass | 0.54% / 4.08% / 15.16% | 0 | 78m10s |

All four ran native Linux/AMD64 with four available logical CPUs and two
available physical cores. The artifacts recorded Python 3.12.16, Rust/Cargo
1.100.1, Criterion 0.5.1, and the `bench` profile. The Ubuntu 22.04
`diff_project` result had paired deltas `+143 ns` (+2.26%), `+78 ns` (+1.22%),
and `+792 ns` (+12.37%). Only the third pair crossed both unchanged gates;
the aggregate was `+143 ns` (+2.26%), so the benchmark remains inconclusive
and blocks the A/A control. There were no regression classifications. The
four A/A jobs used 286m46s of hosted runner time over 80m11s of wall time;
the complete workflow, including controls, took 81m09s of wall time. The
reported pair spread describes within-run measurements and does not establish
how often a future release comparison will be blocked.

The first path-normalized matrix [51200224531](https://github.com/trickle-labs/pg-trickle/actions/runs/51200224531)
ran on synthetic merge commit `be5d5ec5d6d222b8f6f7b188d41fb05e28aacd3d`
from PR head `c2a5eefe01d66aa4c314c2046432d61b8ae2ed3b` and base
`f862a40906145456b1b77b7519ef2bfb90e63150`. Baseline and candidate were the
same source commit, and every shard verified identical build manifests.

| Runner / observed CPU / image | Target | Result | Benchmark outcomes | Absolute paired change median / p95 / max | Material pairs | Job time |
|---|---|---|---:|---:|---:|---:|
| Ubuntu 22.04 / Intel Xeon Platinum 8573C / `20261213.390.1` | `diff_operators` | Pass | 46 pass | 2.65% / 10.74% / 17.55% | 0 | 65m03s |
| Ubuntu 22.04 / AMD EPYC 9V45 / `20261213.390.1` | `refresh_bench` | Inconclusive | 65 pass, 2 inconclusive | 4.12% / 11.07% / 25.20% | 2 | 80m31s |
| Ubuntu 24.04 / AMD EPYC 9V74 / `20261129.29.1` | `diff_operators` | Pass | 46 pass | 1.31% / 4.54% / 14.65% | 0 | 58m12s |
| Ubuntu 24.04 / AMD EPYC 7763 / `20261129.29.1` | `refresh_bench` | Inconclusive | 66 pass, 1 inconclusive | 0.58% / 7.88% / 85.26% | 1 | 84m03s |

All four ran native Linux/AMD64 with four available logical CPUs and two
available physical cores. They recorded Python 3.12.16, Rust/Cargo 1.100.1,
Criterion 0.5.1, and the `bench` profile. The 226 benchmark comparisons had
223 passes and three inconclusives, with no regression classifications. The
Ubuntu 22.04 differential shard ran on the same CPU model and image as the
previous pre-path-normalization matrix; its `diff_project` benchmark changed
from inconclusive to pass. Across the whole matrix, however, two of four
shards were inconclusive, compared with one of four before path normalization.
Path normalization alone therefore did not reduce the observed blocking
shard count.

All three material pairs occurred in the second pair block, whose fixed order
was baseline then candidate. Those outliers were `dag/build_linear_chain/100`
and `dag_incremental/full_rebuild_comparison/100` on Ubuntu 22.04, and
`frontier_json/deserialize/10` on Ubuntu 24.04. Their three-pair aggregates
were below both unchanged thresholds, so they remain inconclusive and block
qualification. The within-run percentage spread did not uniformly decrease;
the reported maxima include percentage changes below the 250 ns floor. The
full 10% relative and 250 ns absolute policy is unchanged.

The four A/A jobs used 287m49s of hosted runner time over 84m04s from the
first A/A start to the last completion. The full workflow, including controls,
used 301m13s of job time over 84m53s of wall time. Both measured regression
controls passed on both Linux/AMD64 runner classes. This evidence motivated
seeding and recording the orientation of each adjacent pair from the workflow
run ID and shard ID.

The seeded-order matrix [51218742156](https://github.com/trickle-labs/pg-trickle/actions/runs/51218742156)
ran on synthetic merge commit `c59e7b498afa64f97f6d7606d9242a21aea5c31b`,
from PR head `b72aafba3f54b7ca91120f22fbf2bc115ada5dde` and the same base
`f862a40906145456b1b77b7519ef2bfb90e63150`. Baseline and candidate were
identical source and build identities in every shard. The seed selected each
order before measurement; `B` is baseline and `C` is candidate.

| Runner / observed CPU / image | Target | Result | Benchmark outcomes | Absolute paired change median / p95 / max | Material pairs | Order | Job time |
|---|---|---|---:|---:|---:|---|---:|
| Ubuntu 22.04 / AMD EPYC 7763 / `20261213.390.1` | `diff_operators` | Inconclusive | 45 pass, 1 inconclusive | 1.27% / 5.23% / 12.28% | 1 | `CBBCCB` | 65m59s |
| Ubuntu 22.04 / Intel Xeon Platinum 8573C / `20261213.390.1` | `refresh_bench` | Pass | 67 pass | 1.01% / 5.97% / 25.96% | 0 | `CBBCCB` | 85m43s |
| Ubuntu 24.04 / AMD EPYC 7763 / `20261129.29.1` | `diff_operators` | Inconclusive | 45 pass, 1 inconclusive | 1.11% / 6.77% / 12.45% | 1 | `BCCBBC` | 62m01s |
| Ubuntu 24.04 / AMD EPYC 9V74 / `20261129.29.1` | `refresh_bench` | Inconclusive | 66 pass, 1 inconclusive | 0.57% / 4.97% / 19.78% | 1 | `BCBCBC` | 78m47s |

All four ran on Microsoft-hosted native Linux/AMD64 runners with four available
logical CPUs and two available physical cores. They recorded Python 3.12.16,
Rust/Cargo 1.100.1, Criterion 0.5.1, and the `bench` profile. Each of the four
raw Criterion archive sizes and SHA-256 digests matched its report; baseline
and candidate build manifests were identical. Across 226 comparisons, 223
passed, three were inconclusive, and none were classified as regressions.

The seeded matrix produced the same three inconclusive benchmark comparisons
as the fixed-order matrix, but they were spread over three of four shards
rather than two of four. All three material pairs occurred in pair 3, despite
different pair orientations. The inconclusives were
`diff_aggregate/count_star_1group` on both differential shards and
`frontier_json/deserialize/20` on Ubuntu 24.04 refresh. Their aggregates were
below both unchanged thresholds; each had one material pair. This is not a
passing A/A matrix and does not demonstrate fewer qualification blocks.

Typical paired spread fell: median absolute pair change moved from 2.65% to
1.27% on Ubuntu 22.04 differential, 4.12% to 1.01% on Ubuntu 22.04 refresh,
1.31% to 1.11% on Ubuntu 24.04 differential, and 0.58% to 0.57% on Ubuntu
24.04 refresh. Tail spread was mixed: p95 fell on three shards and increased
from 4.54% to 6.77% on Ubuntu 24.04 differential; maximum spread decreased on
three shards and rose slightly from 25.20% to 25.96% on Ubuntu 22.04 refresh.
Raw Criterion samples show that the outlying estimates were generally stable
within each process run but shifted between separate runs. This points to
between-process runner state or placement; the run did not record which logical
CPU each benchmark process used.

The seeded A/A jobs used 292m30s of hosted runner time over 85m48s wall time.
The full workflow, including regression controls, used 309m04s of runner-job
time over 86m32s. The prior fixed-order matrix used 287m49s / 84m04s for A/A
and 301m13s / 84m53s for the full workflow. Both seeded-order measured
regression controls passed: +100.16% / +52.54 µs on Ubuntu 22.04 and +98.87%
/ +59.60 µs on Ubuntu 24.04, with all three pairs material on both.

The next measurement experiment pins all six benchmark processes in each
shard to the first available logical CPU, records that CPU ID per sample, and
keeps the 10% / 250 ns policy, Criterion settings, and three pairs unchanged.
This tests whether CPU migration contributed to between-process shifts; it is
a hypothesis, not a result. The seeded-order evidence above remains retained
and is not replaced by the follow-up.

The first CPU-pinning validation attempt, [workflow 51236836773](https://github.com/trickle-labs/pg-trickle/actions/runs/51236836773),
did not collect benchmark measurements. Its controls job found two test
fixtures that mocked Linux environment collection without the newly required
CPU identity; measurement and regression-control jobs were skipped. The
fixtures were corrected in candidate `b4fba8a1`; the failed first attempt is
retained as a harness-test failure and is not A/A evidence.

During this experiment, `main` advanced from the PR's base snapshot
`f862a40906145456b1b77b7519ef2bfb90e63150` to
`de1d62780e50253b011ca541ec3384c59494f9e2`. That includes refresh commit #1798,
which changes `src/refresh/merge` and can affect the `refresh_bench` workload.
The CPU-pinned workflow checked synthetic merge commit
`9898060de788b3fcabd71cc502efbb1c8e9dfe37`, whose parents are the current main
`de1d62780e50253b011ca541ec3384c59494f9e2` and candidate
`b4fba8a1fd81240658ab521651165bbbe0ea28da`. A/A measurements within each
current shard still compare identical source/build identities, but refresh
spread comparisons with the earlier matrices are not a controlled source-only
comparison. The `diff_operators` production paths were not changed by the
intervening main commits.

Earlier attempts and their outcomes are retained rather than included in the
current-head aggregate:

| Run | Outcome |
|---|---|
| [51110449155](https://github.com/trickle-labs/pg-trickle/actions/runs/51110449155), earlier harness commit | Ubuntu 22.04 jobs stopped before measurement because cached `cargo-pgrx` required unavailable `GLIBC_2.39`; both Ubuntu 24.04 targets passed (46 and 67 benchmarks, zero material pairs). Those reports lacked the Python version field. |
| [51117245025](https://github.com/trickle-labs/pg-trickle/actions/runs/51117245025), before Python pin | Ubuntu 22.04 jobs failed before measurement because Python 3.10 lacked `tomllib`; they produced no Criterion evidence. Ubuntu 24.04 refresh was inconclusive (1/67); Ubuntu 24.04 differential was cancelled at the 90-minute job timeout without a report. |
| [51119576732](https://github.com/trickle-labs/pg-trickle/actions/runs/51119576732), corrected setup before base update | Controls passed; two A/A targets passed and two were inconclusive as shown above. |
| [51159788220](https://github.com/trickle-labs/pg-trickle/actions/runs/51159788220), same benchmark code on the final base before Dockerfile stubs | Both differential targets were inconclusive (45 pass, 1 inconclusive each) on `diff_aggregate/count_star_1group`, with one material pair despite identical binary hashes. Ubuntu 22.04 refresh passed 67/67; Ubuntu 24.04 refresh had two inconclusives (`frontier_json/deserialize/10` and `/20`). The raw evidence remains retained; these unfavorable samples are not replaced by the later run. |

Comparator unit controls cover identical estimates, a regression at the 250 ns
floor above 10%, the strict 10% boundary, a below-floor change, and an
isolated material pair warning. Malformed, incomplete, and mismatched evidence
tests fail closed; the assembler also verifies and carries diagnostic warnings
into the merged release evidence.

The methodology workflow measures a deliberate near-threshold regression
through Criterion on Ubuntu 24.04. Its isolated `criterion_control`
benchmark raises a deterministic CPU loop from 20,000 to 22,500 iterations
(12.5%). Each side uses 20 samples, a 2-second measurement target, and a
1-second warm-up. The control passes only when the unchanged 10% and 250 ns
median gate classifies the regression. This exercises actual
Criterion estimates and the shared execution context without changing an
engine benchmark or adding the control target to the release inventory.

Earlier shared-context controls in [run 51255769773](https://github.com/trickle-labs/pg-trickle/actions/runs/51255769773)
detected a roughly 100% CPU-loop regression on Ubuntu 22.04 and 24.04 with
all three pairs material. Those controls showed sensitivity to a large change;
the new 12.5% control will test sensitivity close to the release thresholds.

Methodology and scheduled/manual comparison artifacts retain raw reports and
Criterion samples for 90 days.

Run [51141861642](https://github.com/trickle-labs/pg-trickle/actions/runs/51141861642)
used 291m18s of hosted runner time over 89m49s of wall time. Each A/A shard
used six complete benchmark invocations, 100 samples, a
5-second measurement target, and a 1-second warm-up. Release qualification
continues to require native Linux/AMD64. The A/A workflow is methodology
validation only; it did not start v0.111.0 release qualification.

## Approved median rule against completed Ubuntu 24.04 A/A evidence

Recomputing completed Ubuntu 24.04 reports with the median rule and
unchanged thresholds changes four old single-pair inconclusives into passes
with warnings. Across the eight completed U24 A/A target runs in workflows
51200224531, 51218742156, 51237715153, 51240706859, and 51255769773, the old
rule would block five shards and the median rule blocks one. This is an
observed count from a small diagnostic sample, not an estimated reduction in
the general false-positive probability. Incomplete refresh runs in 51237715153
and 51240706859 remain invalid evidence and are excluded from that count.

The remaining block is important. In workflow 51255769773, identical Ubuntu
24.04 `diff_operators` builds on an AMD EPYC 7763 produced a median change of
**+10.61% / +684.4 ns**, with two of three pairs material. That is a false
median regression under A/A. The recorded order was candidate-first in all
three pairs, so the bounded next check used the revised seeded balanced order
and a 12.5% measured negative control. Its completed outcome is documented
below.

The predeclared bounded validation was one U24 run with the two A/A shards
(`diff_operators` and `refresh_bench`, 113 comparisons total) plus one measured
12.5% regression control. The acceptance criteria required both A/A shards to
have valid complete evidence and zero median regression classifications, the
measured control to cross the median gate, and archive checksums and negative
tests to pass. Any invalid shard or missed control blocks acceptance. A median
false regression on identical code rejects shared-runner qualification; do not
repeat a run to seek a favorable sample.

The v0.110.0 qualification runs and the 23–24% P5 baseline shift remain
evidence of environment variability. This change does not alter the engine or
the 10% relative / 250 ns absolute thresholds. The maintainer has approved the
isolated-outlier policy, subject to the conditions recorded in #1783 and
PR #1797. This approval does not start v0.111.0 release qualification or
publication.

## Bounded Ubuntu 24.04 validation outcome

The predeclared validation completed once on workflow
[51278743726](https://github.com/trickle-labs/pg-trickle/actions/runs/51278743726)
at candidate `af367c87905d49e818846aa3a3373728648088e8`. Both identical-build
shards passed, and the real Criterion negative control detected a slowdown
just above the release thresholds.

| Target | Hosted provider / observed CPU | A/A result | Absolute paired change median / p95 / max | Material pairs | Job time |
|---|---|---:|---:|---:|---:|
| `diff_operators` | Amazon EC2 / Intel Xeon 6975P-C | 46/46 pass | 1.239% / 4.453% / 9.544% | 0 | 67m20s |
| `refresh_bench` | Microsoft / Intel Xeon Platinum 8573C | 67/67 pass | 0.785% / 5.947% / 20.491% | 0 | 1h42m36s |

Across all 113 comparisons and 339 paired observations there were no median
regressions, material pairs, or diagnostic warnings. Each report's raw archive
size and SHA-256 matched the downloaded file. The refresh maximum was a
**+20.49% / +45.77 ns** individual pair on
`frontier_json/deserialize/1`; its three-pair median was **+17.96% / +40.24
ns**, below the 250 ns floor. This is why the unchanged absolute threshold is
important. The measured regression control increased its CPU loop by 12.5%
and was detected: median **+11.74% / +2,607 ns**, with all three pairs
material. The control ran for 5m22s; comparator and evidence tests passed in
1m23s.

The workflow consumed 176m41s of hosted job time over 1h44m02s wall time. The
refresh shard alone took 1h42m36s. Ubuntu 24.04 is a runner label, not a
machine reservation: the two A/A shards used different providers and CPU
models. Paired runs put both versions on the same host and CPU within each
shard, but future workflow runs can still land on different machines.

Together with the eight earlier completed Ubuntu 24.04 A/A shards, the
median rule changes observed single-pair A/A blocks from five to one. This is
an observed sample count, not an 80% estimate of general false-positive
probability. The one remaining false median regression was the all-candidate-first
run in 51255769773; the current seeded balanced-order shards had zero. The
sample is still too small to estimate a population false-block rate, and the
long refresh duration is a real CI cost. The maintainer approved the
median-of-three policy while retaining both existing thresholds and fail-closed
evidence validation. This does not establish a population false-block rate or
justify calling shared runners consistent or removing review of retained
warnings. If future approved release runs continue to produce false median
blocks or the runtime is unacceptable, dedicated benchmark infrastructure is
the practical next step; this experiment does not schedule further retries.

The policy is authorized and implemented by PR #1797 and takes effect on
`main` after merge. No v0.111.0 release qualification was started.

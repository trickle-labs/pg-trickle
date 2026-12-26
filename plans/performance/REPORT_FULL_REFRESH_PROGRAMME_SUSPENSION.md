# Availability-preserving FULL refresh programme suspension

**Status: Suspended — research preserved; no active implementation or qualification.**
Owner decision, 26 December 2026 · [Programme](https://github.com/trickle-labs/pg-trickle/issues/1519) · [Decision map](https://github.com/trickle-labs/pg-trickle/issues/1842) · [Qualification ledger](https://github.com/trickle-labs/pg-trickle/issues/1846) · [Resumption checklist](#resumption-checklist)

## Executive summary

Pause indefinitely. No release, including v1.0, depends on delivering this feature.
Keep `pg_trickle.full_refresh_strategy = 'locked'` as the production default
and locked FULL as the supported fallback. Use DIFFERENTIAL wherever supported.
Keep Shadow FULL execution contained, including automatic, manual and worker paths.
Preserve safe status, recovery and cleanup of existing state. Shared-path defects
still require independent action.

No measured schedule fits the original scale contract. Repeated infrastructure
stops prevented decisive comparisons. Correctness, recovery and retention
questions remain expensive to settle. The expected return on another immediate
attempt is lower than on production reliability, release recovery and
reproducibility, [TimescaleDB compatibility](https://github.com/trickle-labs/pg-trickle/issues/1659), longevity and v1.0
readiness, operator documentation and adoption. See the [roadmap](../../ROADMAP.md).

**Family A2 remains the preferred unqualified hypothesis.** The historical
schedules failed and the projected A2 schedule was rejected. Neither establishes
impossibility for the same heap or Shadow FULL generally. N1 measured no
database behaviour. There is no remaining authority to run, retry, implement,
merge experimental branches or activate anything.

## Decision and experiment history

Read the owner decisions after each report. They govern where the report's
recommendations or projected PASS cells disagree with the accepted limits.

1. **Field problem and containment.** The [ERP case](https://github.com/trickle-labs/pg-trickle/issues/1486) used a
   25M-row, 61-column, two-source computed UNION ALL and downstream SUM/COUNT.
   Locked rebuilds could block writers for about 500 s. [Differential progress](https://github.com/trickle-labs/pg-trickle/issues/1519#issuecomment-7391602976)
   reduced elective rebuilds without changing the locks on necessary FULLs.
   The [original design](https://github.com/trickle-labs/pg-trickle/pull/1554) led to closed [primitive](https://github.com/trickle-labs/pg-trickle/issues/1557),
   [lifecycle](https://github.com/trickle-labs/pg-trickle/issues/1558), [same-query](https://github.com/trickle-labs/pg-trickle/issues/1559) and [downstream](https://github.com/trickle-labs/pg-trickle/issues/1560)
   milestones. [Containment and shared safeguards](https://github.com/trickle-labs/pg-trickle/pull/1721) shipped separately.
   The [governing plan](../PLAN_FULL_REFRESH_AVAILABILITY.md) preserves the
   original proofs, restrictions and follow-on scope.
2. **December 6–12 · original-scale attempts.** The [scale appendix](https://github.com/trickle-labs/pg-trickle/blob/f2c51ce5bd1608daa199228536ef4c498054620c/plans/performance/REPORT_FULL_REFRESH_SCALE_EVIDENCE.md)
   indexes the locked comparisons, first pin breach (3,254,026,240 B),
   interrupted runs, ten-round nonconvergence and the [mixed timeout](https://github.com/trickle-labs/pg-trickle/issues/1601).
   The latter staged 8,048,068 rows, then went about 91 minutes without
   recorded progress. Attribution remains open. Preserve the original failed
   wait gate, the 8-wait versus 6-wait discrepancy and the subsequent
   [inconclusive attribution](https://github.com/trickle-labs/pg-trickle/issues/1561#issuecomment-7590393252).
   [Extended insert attempts](https://github.com/trickle-labs/pg-trickle/issues/1612) used special 20-round, 7,200 s,
   16 GiB profiles. A reached 8,000 pending but staged 18,090,002 images,
   spent 3,321.970 s comparing and used 46.716 GB of temp. B exhausted
   20 rounds before staging despite a 25M diff allowance. Peak CDC reached
   7.45 and 9.70 GB. Neither qualifies the ordinary profile.
3. **December 17–18 · publication and storage.** [Direct append](https://github.com/trickle-labs/pg-trickle/blob/59ef6e266af9d8a1c6043a964962bbedecf05244/benchmarks/shadow-full-materialization/README.md)
   saved about 9% on selected cases but left full-window staging. Separating
   CDC copy from the exclusive section helped identify lock costs. Dense
   stable-OID DML rewrote indexes and generated 1.26–1.32 GB WAL versus
   about 0.62 GB for rename. Signed segment references avoided a copy, but
   [direct reading](https://github.com/trickle-labs/pg-trickle/blob/59ef6e266af9d8a1c6043a964962bbedecf05244/benchmarks/shadow-full-materialization/direct-reader-results.md)
   blocked writers with no clear win. The [generation closeout](https://github.com/trickle-labs/pg-trickle/pull/1739#issuecomment-7834733621)
   covers the standalone model, redundant locked copy, stable view, direct
   construction, scheduled handoff failures and repair logs. A restricted
   repaired 20K replacement and five differential cycles matched. Both paths
   still made about 35.9M staged visits for 11,988 images. Combined indexing
   and statistics improved one plan but did not isolate the cause or sustain
   demand. Three uncommitted allocations each left 49,152 unexplained bytes.
   Stable-view storage and direct segment reading stay stopped absent
   materially different evidence and owner approval.
4. **December 26 · frozen baseline.** The [first assessment](https://github.com/trickle-labs/pg-trickle/blob/f2c51ce5bd1608daa199228536ef4c498054620c/plans/performance/REPORT_FULL_REFRESH_ARCHITECTURE.md),
   [Phase 4 decision](https://github.com/trickle-labs/pg-trickle/issues/1844#issuecomment-8078762573) and
   [Phase 6–8 decision](https://github.com/trickle-labs/pg-trickle/issues/1845#issuecomment-8078880143) chose a private
   logged heap, frozen readable live table and bounded rename. The
   [qualification plan](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/PLAN_FULL_REFRESH_EXPERIMENTAL_QUALIFICATION.md)
   ordered the five experiments below. [Experiment 1 arithmetic](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_SCHEDULE_FEASIBILITY.md)
   allows 1,000 s at 5,000 net inserts/s from current live. Construction
   plus five indexes took 1,299.685 and 1,174.644 s, implying 6,498,425 and
   5,873,220 images before replay. [Consolidated decision](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_EXPERIMENTAL_QUALIFICATION.md).
5. **Incremental optimization concluded.** The [schedule envelope](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_SCHEDULE_ENVELOPE.md)
   left about 31–145 s of ideal construction at historical service rates.
   A stress projection left only about 55 MB of physical retention margin.
   The [approved screen](https://github.com/trickle-labs/pg-trickle/issues/1851#issuecomment-8089997762) and
   [five-lane results](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_CONSTRUCTION_SCREEN.md)
   show a verified 200K mixed pair (10.645 → 6.179 s, 1.72×). The 3.5M
   control hit 8 GiB + 4,096 B during verification. Zero large pairs
   completed. [First-scan analysis](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_ROW_PROBE.md)
   found heavy write waits. The [revised admission](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_INDEX_ORDER_ADMISSION.md)
   rejected the pair on cache and time risk. After the file-only pass,
   the [last control](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_INDEX_ORDER_RESULT.md)
   stopped during setup before either index. No order verdict.
6. **Supersession and stop.** The [non-monolithic reassessment](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/plans/performance/REPORT_FULL_REFRESH_NON_MONOLITHIC_REASSESSMENT.md)
   is the research baseline. [Conditional A2 adoption](https://github.com/trickle-labs/pg-trickle/issues/1853#issuecomment-8093628511)
   superseded the frozen-live prerequisite and the deferral of independent
   generations **for architectural proof only**. It retained the table
   contract, exactness, qualification order, safety and rollout gates.
   The [snapshot decision](https://github.com/trickle-labs/pg-trickle/issues/1854#issuecomment-8093724138) selected one
   protected start and rolling visibility. The [N1 request](https://github.com/trickle-labs/pg-trickle/issues/1855#issuecomment-8093807113)
   received one conditional approval. The [first failure](https://github.com/trickle-labs/pg-trickle/issues/1855#issuecomment-8094061689)
   exhausted it. Docker rejected a dedicated 18 GiB APFS bind before even
   the watcher fault control ran. The host mount succeeded. Root cause is
   unresolved. Cleanup verified container absence and image disposal.
   The separate offline 200K forecast was 310.93 s against 300 s. The
   20K estimate of 120.42 s against 150 s supplies no runtime evidence.

| Qualification item | Preserved outcome |
|---|---|
| Experiment 1 · historical frozen-live schedules | **FAIL** |
| Experiment 2 · physical crash recovery | **BLOCKED** |
| Experiment 3 · mixed catch-up attribution | **BLOCKED** |
| Experiment 4 · sustained convergence | **BLOCKED** |
| Experiment 5 · atomic publication and five differential cycles | **BLOCKED** |
| [Stage A verifier preflight](https://github.com/trickle-labs/pg-trickle/issues/1852#issuecomment-8091349329) | **PASS** within tested small PostgreSQL envelope. Original Stage B time screen stopped admission. |
| [Stage B index order](https://github.com/trickle-labs/pg-trickle/issues/1852#issuecomment-8092168394) | **INCONCLUSIVE / interrupted**. Separate revised admission ran zero arms. Final control stopped in setup, zero treatments. |
| File-only verifier | **PASS** for 3,551,000 rows per side on the tested mount. No large installed pass. |
| N1 | **HARNESS_FAILURE**. Zero of five database arms started. No retry. |

## Research branch and evidence index

Use full history and these pins. The research trees are separate from main.
Keep all research PRs, discussions, first failures, branches, quarantines and
checks. During archival the owner marked #1848 and #1856 ready for review
and chose to preserve that state. Review and CI confer no production merge
authority or installed FULL qualification.

| Published branch | Pinned starting point |
|---|---|
| `codex/1612-1561-availability-handoff` | [29878991](https://github.com/trickle-labs/pg-trickle/tree/298789914bb6563e08e9aad77000897018bfaa6c) · [comparison and portable evidence](https://github.com/trickle-labs/pg-trickle/blob/ac50f0dc93c76ce4635d864539267ee99bf64196/benchmarks/full-refresh-availability/results/qualification-catchup-comparison-1612-20261212.md), source A `6655a9bf`, B `64ae71a8`. B has a [public summary](https://github.com/trickle-labs/pg-trickle/blob/33cca80c84315710de5c752ae81ac364d2fe5174/benchmarks/full-refresh-availability/results/1612-phase35-20261210-attempt-1-summary.md). Its private raw trace was not verified here. |
| `codex/1561-phase4-availability-harness` | [Phase 4 draft](https://github.com/trickle-labs/pg-trickle/pull/1711) · [59ef6e26 reports, plans and logs](https://github.com/trickle-labs/pg-trickle/tree/59ef6e266af9d8a1c6043a964962bbedecf05244/benchmarks/shadow-full-materialization) |
| `feat/1519-shadow-full-phase5` | [Eligibility draft](https://github.com/trickle-labs/pg-trickle/pull/1720) · [8f178e46](https://github.com/trickle-labs/pg-trickle/tree/8f178e465691816acd5aa4957b1d03148e58369a) · prior `backup/pr-1720-before-restructure-222f35de` |
| `experiment/generation-lifecycle-installed` | [Installed research](https://github.com/trickle-labs/pg-trickle/pull/1739) · [ddba9283 recovery, direct and repair records](https://github.com/trickle-labs/pg-trickle/tree/ddba928332f949d290ab38d68f8ea416cdc03c33/benchmarks/generation-lifecycle) |
| `research/preserve-qualification-evidence` | [Preservation draft](https://github.com/trickle-labs/pg-trickle/pull/1742) · [2c058645 inventory](https://github.com/trickle-labs/pg-trickle/blob/2c058645c80c2ae66c28c06bcf985ef9cc5df543/benchmarks/RESEARCH_EVIDENCE_ARCHIVE.md) including the `3b25bf55` patch and standalone `experiment/generation-lifecycle` bundle at `ccf1bb47` |
| `research/full-availability-reassessment` | [f2c51ce5 assessment and scale appendix](https://github.com/trickle-labs/pg-trickle/tree/f2c51ce5bd1608daa199228536ef4c498054620c/plans/performance) |
| `research/1519-phase4-experimental-qualification` | [Schedule PR](https://github.com/trickle-labs/pg-trickle/pull/1848) · [2a559795 screen JSON](https://github.com/trickle-labs/pg-trickle/blob/2a559795221248bd7144c7713a3b228431f8ce59/benchmarks/full-refresh-availability/results/phase4-schedule-screen-20261226.json) |
| `research/1850-full-schedule-envelope` | [f2d4d07f](https://github.com/trickle-labs/pg-trickle/commit/f2d4d07fb6ef91d11d6db877b656a301c6a4d3d1) · [schedule decision](https://github.com/trickle-labs/pg-trickle/issues/1850#issuecomment-8089914722) |
| `research/1851-bounded-construction` | [39d0cd14](https://github.com/trickle-labs/pg-trickle/commit/39d0cd147f68ad227332be7555fb19adc507786a) · three arms, seven cancelled |
| `research/phase4-row-probe-screen` | [71746c10](https://github.com/trickle-labs/pg-trickle/commit/71746c10d0d0d952a9d8af2ae12f8a2cf7cbf01a) includes `86fc7332` analysis, `5bd77750` Stage A, `b4a4322c` admission and final records |
| `research/1519-non-monolithic-architecture-reassessment` | [34d5d571](https://github.com/trickle-labs/pg-trickle/tree/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579) · includes all five raw bundles below. Research source `f28cef3e04b97fc7bebab8a1a7d5404912882887`, PG 18.7, image and generator pins in the run records. |
| `research/1855-n1` | [Harness PR](https://github.com/trickle-labs/pg-trickle/pull/1856) · [406e7c20 preflight sources](https://github.com/trickle-labs/pg-trickle/tree/406e7c20b2b69b08ba4dac1392b815b6ede69d58/benchmarks/full-refresh-availability/n1) · [7da77e4d failure and offline instructions](https://github.com/trickle-labs/pg-trickle/blob/7da77e4d5a89d4c2341674b7a9f01de871dc9993/benchmarks/full-refresh-availability/results/n1-20261226T131214Z-01/README.md) |

### Offline verification

The [archive guide](../../benchmarks/EVIDENCE_ARCHIVE.md) describes retrieval
using archive ID `research-evidence-pr-1742-v1` from the public release
of [evidence-1617-v1](https://github.com/trickle-labs/pg-trickle/releases/tag/evidence-1617-v1).
For `research-evidence-pr1742-2c058645.tar.gz` the published size is
870,150,343 bytes and SHA-256 is
`5843736515b3ce9746333ba5a20d225101956f38d8170ad360cbd9732c8edade`.
The [manifest](../../benchmarks/EVIDENCE_MANIFEST.json) SHA-256 is
`c8bf3ba9b6b28d20921703a5cd0acd9eec431309b909c3693ee202f8733910c7`.
Release metadata matched the [inventory](../../benchmarks/SHA256SUMS.txt).
The compressed asset itself was not downloaded or rehashed. All 3,020 source
blobs at `2c058645c80c2ae66c28c06bcf985ef9cc5df543` matched the manifest by
size and SHA-256, including all 3,014 run entries in `SHA256SUMS.local-archive`.
To repeat, stream each manifest path via `git show "$source_revision:$path"`
and compare length and digest. The embedded standalone bundle verified with
complete history. No unique programme history was found only on local branches.

| Later evidence under `benchmarks/full-refresh-availability/results/` | SHA-256 |
|---|---|
| [1851-construction-20261226/raw.tar.gz](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results/1851-construction-20261226) | `9f31743219bc78da9fb203d6cb9f5121db10593e1c152998a22cb481ff3653b0` |
| [1852-file-merge-20261226/raw.tar.gz](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results/1852-file-merge-20261226) | `73826c0f01b570d3017e8519ffe8bc0a46737e140bf938b181dab43f6a1c2621` |
| [1852-index-order-admission-20261226/raw.tar.gz](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results/1852-index-order-admission-20261226) | `66860fa1eb09ded3f61ce2a13be16e3459df0feffd28f37a9e7ba57b97c3e59d` |
| [1852-index-order-control-20261226/raw.tar.gz](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results/1852-index-order-control-20261226) | `64801cf06abfaec79ebf6c3b25db358a8bd006251505e68ffdb75c543d200bb3` |
| [1852-probe-20261226/raw.tar.gz](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results/1852-probe-20261226) | `0cd54dfd14e30f9622275651ba0a634745ff023de04622fe3481364e43c58d8e` |
| [n1-20261226T131214Z-01/MANIFEST.sha256](https://github.com/trickle-labs/pg-trickle/blob/7da77e4d5a89d4c2341674b7a9f01de871dc9993/benchmarks/full-refresh-availability/results/n1-20261226T131214Z-01) | `d5dbe71f34367529284bbf473e1572712446c4b1e26072c9c70ed64edb704834` |
| [phase4-schedule-screen-20261226.json](https://github.com/trickle-labs/pg-trickle/blob/34d5d57104eb6f4d5868e0b65b8c65b03dfd2579/benchmarks/full-refresh-availability/results/phase4-schedule-screen-20261226.json) | `68b854abd0731a94791e51302776398fcf58963fda7e2e582d5bc4b2950d3f4f` |

From a clone with the named research refs fetched, inspect only. The subtree
form avoids top-level export exclusions. Use a fresh scratch directory.

```sh
set -eu
dir=$(mktemp -d)
export GIT_DIR=$(git rev-parse --absolute-git-dir)
git show 2c058645c80c2ae66c28c06bcf985ef9cc5df543:benchmarks/local-worktree-preservation/generation-lifecycle.bundle > "$dir/lifecycle.bundle"
git bundle verify "$dir/lifecycle.bundle"
for rev in 34d5d57104eb6f4d5868e0b65b8c65b03dfd2579 7da77e4d5a89d4c2341674b7a9f01de871dc9993; do
  git archive "$rev:benchmarks/full-refresh-availability" | tar -xf - -C "$dir"
done
cd "$dir/results"
for f in */MANIFEST.sha256 */SHA256SUMS; do
  (cd "${f%/*}" && shasum -a 256 -c "${f##*/}")
done
for f in */raw.tar.gz; do gzip -t "$f"; tar tzf "$f" >/dev/null; done
cd n1-20261226T131214Z-01
```

Continue with **Reproduce offline only** in the N1 README above (Python 3.14).
All 26 entries across six manifests verified, all five bundles passed gzip and
tar inspection, and the settings and forecast outputs reproduced byte-for-byte
(expected forecast exit 2). Keep the raw commands as provenance. Do not run the
archived drivers.

## Reusable harness assessment

See the Stage A, file-merge, control and N1 directories above for the originals.
[Independent extraction assessment](https://github.com/trickle-labs/pg-trickle/issues/1857)
covers only the generic verifier and file fixtures.

| Component and purpose | Tested | Limit | Other use | Dependencies | Recommendation |
|---|---|---|---|---|---|
| External sort for exact comparisons beyond RAM | Installed PostgreSQL Stage A at 20K and 200K against EXCEPT ALL. File-only 3,551,000 rows per side, 41+41 runs, 0 missing / 0 extra, 65.693 s, 68,760 KiB RSS | Large installed comparison unproved | Upgrade and differential oracles | C, binary COPY framing, scratch | Extract separately |
| Streaming merge compares full bytes and lengths and counts both signs per occurrence | Duplicate multiplicities, NULL vs empty, trailing differences and malformed input controls | Representation-sensitive. Requires compatible encoders | Restore and export checks | Sorted runs, exact framing, no hash equality | Keep with sorter |
| Bounded runs reject oversized work | Normal build and bounded fixtures | 64 MiB arena, 262,144 offsets, 1 MiB records, 64 runs and 3 GiB per side, 256 MiB verifier, 7 GiB scratch | CI memory budgets | Checked allocation and disk reservations | Keep limits and rejection tests |
| Cache discard controls residency | File-only pass with write discard, consumed 1 MiB windows and EOF tail | Advisory, no guaranteed eviction under database pressure | Large file checks | Linux file advice, cgroup and mount behaviour | Preserve and retest per platform |
| TERM and owned scratch cleanup prevent false success | File-only exit 143 and cleanup within 80 ms, small database cancellation, rejected N1 container removed | No N1 runtime cleanup or crash proof | Disposable test runners | Run identity, process and mount ownership, database receipts for rollback | Extract file cleanup only |
| Admission forecast rejects an unsafe timing plan | Offline N1 model and prior Stage B screens | Estimates omit contention and growth | Benchmark admission | Historical widths, rates, cut and teardown schedule | Preserve inputs, recalibrate independently |
| High-water monitor separates ticks and disk writes | Archived 186.160 ms gap detected. New monitor built, no guest samples | No stress, continuity or peak proof | Resource-constrained CI | Linux cgroup v2, reserved CPU, ring and watchdog | Defer runtime reuse |
| Connection factory checks effective timeout before work | 12 synthetic roles accepted and 36 bad settings rejected | No backend, reconnect or worker enforcement proved. Scheduler override starts at 100 ms | Setup and lock-sensitive suites | Session registry, startup options, isolated manual dispatch | Preserve fixtures, defer enforcement claims |
| Manifests and offline replay bind inputs to verdicts | Checks above and mount error retained | No complete N1 database driver or service evidence | Any qualification archive | Git objects, SHA-256, Python, retained logs | Reuse format independently |

Keep normal verifier source SHA-256
`245af7ef56c03b13b915672d3ab633af4d5eeeec2d84c4f2a6efdfde771f5b6e`
and its cache policy. The N1 preflight reproduced the binary digest only.
No verifier optimization programme is open.

## What a future proof must establish

The [Phase 4 qualification](https://github.com/trickle-labs/pg-trickle/issues/1561) and
[Phase 5 eligibility](https://github.com/trickle-labs/pg-trickle/issues/1562) contracts still apply. The A2
exception brings [independent progress](https://github.com/trickle-labs/pg-trickle/issues/1800) forward for proof.
[Compatible semantic deployments](https://github.com/trickle-labs/pg-trickle/issues/1801) and
[dependent dbt requests](https://github.com/trickle-labs/pg-trickle/issues/1802) remain deferred indefinitely.

- **Composition.** Require disjoint exhaustive half-open ranges with open
  ends, explicit NULL routing, fixed composite order and branch identity.
  Every output occurrence must depend only on inputs in its range. Both
  query evaluation and signed changes must decompose by bag union. Start
  with same-query scans, deterministic filters, routing-preserving projections
  and the original key-partitioned UNION ALL. Exclude joins, global
  aggregation, DISTINCT, windows and volatile operations. Reject broken
  CDC, TRUNCATE, schema drift, OID dependencies and incompatible snapshots.
  Use locked FULL where safe and allowed, otherwise defer.
- **Continuity.** Use the protected post-lock export/import and committed
  logged pin once. Repeated SHARE violates the post-start guarantee. At
  each fresh REPEATABLE READ snapshot, scan the complete retained overlap
  above the previous safe floor. A delayed earlier writer invalidates scalar
  LSN ordering. Require committed images stamped with non-null top-level
  xid8 and first visibility in this snapshot. Hold prepared and delayed
  transactions until resolved. Count complete transactions once across
  all sources. Route deletes and inserts separately for every move.
  Prior ranges receive exactly their changes, the new range reflects its
  snapshot, future ranges wait. Commit data, ledgers, pins and progress
  together. By induction each completed range then equals its restriction
  at that cut. Exhaustiveness gives the whole bag once all ranges align.
- **Publication.** Maintain one private logged heap with inline nonunique
  probe and two reporting-index waves. Give live priority and preserve
  independent frontiers. From a common comparison per unit, sum
  `(candidate − actual live) + Δcandidate − Δlive` to a single proven
  writer-safe frontier. Cancel only exact signed occurrences. Revalidate
  generation and catalog, use a fresh output position, publish atomically
  with receipt and bounded rename, preserve name and logical ID, then
  retire separately. Prove subsequent differential correctness.
- **Storage.** Keep visibility distinct from the writer-closed prefix.
  Respect the oldest entitled consumer and all pins, including paused
  downstreams. Test preallocated logged CDC segments with continuous capture,
  sealed ranges, durable retirement intent, ownership and entitlement fences
  through detach, restart and verified drop. Quarantine ambiguity. Measure
  actual release including indexes, TOAST, detached and pending files via
  `pg_total_relation_size` and allocation inventories. DELETE, ordinary
  vacuum and logical retirement give no guaranteed space. Plain buffers
  are a control. Existing eligibility and blocking detach are insufficient.

Rolling units alone still freeze live debt (A1). Moving live alone leaves the
whole-build candidate pin (B). In-place selective repair (C) cannot generally
replace damaged storage atomically. Keep native **candidate** partitioning
(D) as an opt-in contingency if probes or global indexes dominate. This is
separate from segmenting CDC. Indirection (E) lacks sufficient contract and
cost evidence. Further scope reduction (F) needs its own product decision.

## Resumption checklist

**Suspended now.** R1 permits reconsideration and offline preparation only.
Any infrastructure test needs explicit bounded authority. Require R2 and R3
before a fresh, separately approved R4 attempt. No unused allowance transfers.

- [ ] **R1 · Product and owner.** Record a maintainer decision to resume,
  named use cases, supported scope and exclusions, expected user benefit,
  budget and opportunity cost relative to independent priorities.
- [ ] **R2 · Enforced environment.** Pin a reproducible disposable PostgreSQL
  image, tools, workload and harness. Resolve the Docker/APFS rejection or
  prove equivalent hard quotas. Preserve the linked N1 admission packet,
  including 10 CPUs, 8 GiB hard aggregate, 6 GiB acceptance, no swap,
  18 GiB quota and tighter component and early stops. Require kernel peaks
  or enforced bounds, no missing samples, ≤100 ms gaps through teardown,
  <50 ms in 5 s stress and rejection of every injected failure. Investigate
  the 186.160 ms gap and flush path. Setup omitted the timeout and waited
  52.254 ms. Verify 25 ms on every applicable connection, reconnect and
  worker before work, including overrides and a controlled conflict.
  Demonstrate bounded cancellation, <1 s scratch cleanup and ownership
  checks. Advisory monitoring cannot substitute for enforcement.
- [ ] **R3 · Global feasibility.** Supply a quantitative schedule with
  operational headroom. Never reset counters at unit or wave boundaries.
  Include admission, both generations, mixed amplification, reconciliation,
  publication and cleanup. Seek a separate owner decision on any scope or
  contract change. The rejected projection fails the following tests.

  | Budget | Required accounting |
  |---|---|
  | Images | Historical signed input guard **below 5M** including debt and I + D + 2U. At fixed 5K/s, 1,043–1,198 s yields 5,215,000–5,990,000 inserts. Separately enforce ≤5M staged downstream D/I cumulatively before cancellation. Record scans, repeats, processed images, peak outstanding debt and final exact residual separately. |
  | Time | 1,800 s and ten advancing rounds globally, including waves and drain. 25 units need 24 intermediate advances. Eight use seven before waves. Require unheld ≤10K pending and abort on the third consecutive hold or failure to progress. |
  | Space | Peak physical CDC ≤2 GiB across sources, guard before 1.8 GiB. Preserve 2.5× admission and 32 GiB incremental workspace across host and VM, earlier 26 GiB combined stop and all separate reserves. About 61 GB generated WAL says little about peak retained WAL. Measure recycling, checkpoints, archiving, slots and replica lag. A soft WAL target guarantees no cap. Sources and two silver copies plus sampled WAL project to 33.63 GiB before gold, scratch or cancellation reserve. |
  | Availability | Handoff ≤5 s and cutover ≤10 s. Attributable writer waits <100 ms at start, zero thereafter. Reader waits <50 ms at cutover, zero READ COMMITTED errors. Include cumulative queues, holds, flush and commit. Require exact backend attribution and unrelated progress. |

**Bounded proof only.** Each subsequent study needs its own approval. Require
R4–R6 before returning to implementation. Keep every first failure and stop
on any discrepancy, lost evidence or threatened limit.

- [ ] **R4 · Executed correctness.** A newly approved N1 or equivalent must
  prove the above invariants with real concurrent database histories,
  all movement directions, rollback, delayed and prepared commits, NULLs,
  duplicate and composite identities, independent live progress and physical
  release. Compare every transition and downstream residual with an independent
  writer ledger and exact oracle. Reject missing, doubled, misclassified
  and prematurely retired changes. Require publication and five differential
  cycles. The expired 45-minute envelope covered only 20K mixed, 200K live,
  plain and segmented controls, and 20K cancellation. Resolve the time miss
  first. Preserve matched probe controls, 2 s live cadence, maximum lag 5 s,
  refresh p95 ≤2 s and ≤1.25× live-alone, unrelated 1 Hz lag ≤3 s and
  service above arrivals over each matched interval and the full drain.
- [ ] **R5 · Physical safety.** Explain all three 49,152-byte allocations.
  Prove crash recovery, rollback, restart, ownership-safe cleanup, committed
  receipt recognition and safe retirement. Resolve and independently verify
  [rollback](https://github.com/trickle-labs/pg-trickle/issues/1643), [DDL identity](https://github.com/trickle-labs/pg-trickle/issues/1644),
  [retirement outcomes](https://github.com/trickle-labs/pg-trickle/issues/1645), [budgets through commit](https://github.com/trickle-labs/pg-trickle/issues/1646)
  and [suppressed writes](https://github.com/trickle-labs/pg-trickle/issues/1649). No safety waiver.
- [ ] **R6 · Measured feasibility.** Attribute mixed staged CDC and shared
  catch-up amplification. Measure inline probes, reporting waves, dual
  maintenance, physical release and global convergence under realistic
  writes. Neither 300 s construction nor 11K images/s replay is established.
- [ ] **R7 · Engineering authorization.** Refresh the pinned baseline,
  approve a revised Phase 4–8 plan with successful prerequisite evidence,
  engineering and execution budgets, all original gates and explicit owner
  permission before contained implementation.

**Qualification and activation remain separate.** Require bounded installed
tests, fault coverage, fresh and upgrade evidence, review and applicable CI
before a separately authorized full-scale campaign. Retain matched original
25M insert and mixed workloads, recovery, exact publication, differential,
availability and resource gates. Activation needs successful full qualification,
eligibility and rollout review and a separate affirmative decision. No checklist
item, small test, draft or CI result authorizes it.

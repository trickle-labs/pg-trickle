# Experimental qualification of availability-preserving FULL refresh

**Final verdict: NO-GO — the measured frozen-live schedule fails the first gate.** The gate failure means later experiments cannot responsibly proceed under the approved order. It does not authorize a production change, a new 25M campaign, or relaxation of any qualification limit.

Tracker: [#1846](https://github.com/trickle-labs/pg-trickle/issues/1846), parent [#1519](https://github.com/trickle-labs/pg-trickle/issues/1519). Plan: [Phase 4 experimental qualification](PLAN_FULL_REFRESH_EXPERIMENTAL_QUALIFICATION.md).

## Decision in brief

The owner-selected heap and rename architecture was not reopened. The exact archived attempt measurements confirm the owner's stated first falsification: with the live stream table frozen and 5,000 net inserts/s, 5M signed images permit at most 1,000 seconds from an initially current frontier to the exact cut. The two actual bulk-plus-five-index times were 1,174.644 s and 1,299.685 s, before catch-up. At completion they imply at least 5,873,220 and 6,498,425 insert images, over the unchanged cap by 873,220 and 1,498,425. Initial lag and replay only increase the gap.

The failing assumption is limited and precise: **the measured private-heap bulk-plus-index schedule cannot satisfy the frozen-live image budget at the intended 5,000 inserts/s profile.** A faster same-heap build-to-cut under 1,000 seconds is mathematically possible, but no retained evidence establishes one. Independently advancing live and candidate generations may reduce the residual publication diff; it is a separate Phase 6-compatible question and does not pass the frozen-live Phase 4 gate. It also leaves retention and live-freshness obligations to prove.

## Experiment outcomes

| # | Experiment | Status | Result and next permitted action |
|---|---|---|---|
| 1 | Screen schedules against frozen-table signed-image budget | **FAIL** | Both measured schedules exceed the 5M cap before replay at 5K inserts/s. Stop the approved sequence. See [schedule feasibility report](REPORT_FULL_REFRESH_SCHEDULE_FEASIBILITY.md) and [machine-readable arithmetic](../../benchmarks/full-refresh-availability/results/phase4-schedule-screen-20261226.json). |
| 2 | Prove physical crash recovery | **BLOCKED** | Not run. Requires Experiment 1 PASS. Historical 49,152-byte unidentified allocations remain preserved and quarantined. |
| 3 | Isolate mixed-workload catch-up costs | **BLOCKED** | Not run. Requires Experiments 1–2 PASS. Historical 35,892,072 staged-row visits and the successful index/statistics arm remain historical evidence only. |
| 4 | Demonstrate sustained convergence | **BLOCKED** | Not run. Requires Experiments 1–3 PASS. Existing special-profile attempts exceeded ordinary time/pin/round limits and did not satisfy the exact convergence gate. |
| 5 | Verify exact atomic publication and five differential cycles | **BLOCKED** | Not run. Requires Experiments 1–4 PASS. No new publication or differential-cycle evidence is claimed. |

## Proven results

- The calculation uses exact archived bulk/index measurements at PG 18.7, not projected small-fixture timings. Both historical 25M traces and their full identities/checksums are recorded in the [schedule report](REPORT_FULL_REFRESH_SCHEDULE_FEASIBILITY.md).
- Attempt A reached exact diff staging and failed closed at 18,090,002 signed images against the 5M cap. Attempt B consumed 20 progressing rounds and 3,561.842 seconds of catch-up under a 7,200-second/16-GiB/20-round profile; the final pending probe remained saturated at 10,001 and Phase 3.5 was not reached. Neither is a pass.
- The owner’s ordinary limits remain: 10 progressing rounds, 3 no-progress rounds, 1,800 seconds, 2 GiB pinned CDC, 5M signed images, 10,000 pending rows, 2.5x disk headroom, attributable writer waits under 100 ms during fencing and zero in later build phases, reader cutover waits under 50 ms, and zero READ COMMITTED reader errors. Special historical settings cannot replace these limits.
- Research baseline: `origin/main` `f28cef3e04b97fc7bebab8a1a7d5404912882887`. The reassessment `f2c51ce5bd1608daa199228536ef4c498054620c` is its research child. Historical #1711/#1739 branches are preserved and were not used as this branch’s base.

## Supported but unproven hypotheses

- A concrete build-to-cut path shorter than 1,000 seconds could fit the insert-only signed-image cap if initial lag, replay and publication also fit the remaining budget. It has not been measured.
- Concurrent catch-up may reduce retained CDC during remaining index work, but it does not reduce the frozen-live insert-only output cardinality at the measured completion time. Its service and physical headroom are unmeasured.
- Independent live/candidate advancement could reduce the residual publication difference under the exact #1845 reconciliation equation. It does not establish the frozen-live gate and has no current Phase 4 freshness/pin proof.

## Failed approaches and retained uncertainty

- Serial bulk build, all five indexes, then replay is rejected for the measured 5K/s profile by arithmetic before replay begins.
- The exact Phase 3.5 result of 18,090,002 images disproves using an 8,000-row pending probe as evidence that the final output fits the signed-image cap.
- Lowering the write rate, increasing the cap, increasing time/pin/round budgets, or treating special historical qualification profiles as ordinary limits is outside this authorization.
- The mixed timeout’s roughly 91-minute operation remains unattributed. The 20K repeated scans isolate one cost but do not explain the 25M stall.
- Unspecified numeric freshness limits remain unselected; no value was invented.

## Required owner decision to reopen

The smallest next evidence is a source-bound, bounded measurement of a concrete same-heap schedule that finishes its exact cut inside the cardinality-derived 1,000-second window and also leaves measured replay, pin, time and storage headroom under unchanged limits. It must include all five indexes and exact output cardinality. If that requires a moving live generation, ask the owner to explicitly decide whether to revise the Phase 4 frozen-live gate and sequence the work under #1800; do not treat Phase 6 compatibility as implicit authorization.

No contradiction with the resolved #1844 decision was found: it already rejected the measured 1,175–1,300-second schedules at this write rate. This experiment confirms that decision. No new database was started, no production database was contacted, no container was changed, and no 25M workload was rerun. Current local Docker and PostgreSQL versions were inspection-only; see the schedule report for exact environment details.

## Local validation and evidence limits

- `just fmt`: passed.
- `just lint`: exit 0; repository docs, SQL API, security and agent metadata checks passed. The first build emitted five unused-parameter warnings from installed PostgreSQL 18 C headers during pgrx shim compilation; no Rust lint diagnostic was reported.
- `python3 scripts/gen_plans_index.py --check`: passed. `git diff --check`, JSON parsing and the arithmetic assertions: passed.
- `python3 -m unittest discover -s scripts -p 'test_*.py'`: 625 tests ran, 5 failures, 1 error, 1 skipped. The error was `PermissionError` launching `ps`; the failures in `test_field_regressions` were caused by `Operation not permitted` for `/dev/fd/63` or the resulting harness exit mismatch. This first attempt is preserved; no same-revision retry was made. These tests do not exercise the research documents or an Experiment 1 database workload.
- No installed-extension experiment or database correctness test was run for this candidate. Experiments 2–5 remain blocked by the failed first gate, not passed or waived. No hosted CI result is claimed.

## Artifacts

- [Qualification plan](PLAN_FULL_REFRESH_EXPERIMENTAL_QUALIFICATION.md)
- [Experiment 1 schedule report](REPORT_FULL_REFRESH_SCHEDULE_FEASIBILITY.md)
- [Experiment 1 machine-readable result](../../benchmarks/full-refresh-availability/results/phase4-schedule-screen-20261226.json)
- [Issue tracker #1846](https://github.com/trickle-labs/pg-trickle/issues/1846)

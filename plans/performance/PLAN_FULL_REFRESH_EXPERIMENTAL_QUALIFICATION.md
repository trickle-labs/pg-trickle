# Phase 4 experimental qualification plan

Tracker: [#1846](https://github.com/trickle-labs/pg-trickle/issues/1846), child of [#1519](https://github.com/trickle-labs/pg-trickle/issues/1519).

**Current gate state: Experiment 1 FAIL; Experiments 2–5 BLOCKED.** See [the consolidated result](REPORT_FULL_REFRESH_EXPERIMENTAL_QUALIFICATION.md) and [Experiment 1 schedule report](REPORT_FULL_REFRESH_SCHEDULE_FEASIBILITY.md).

## Scope

Collect bounded empirical evidence for the resolved Phase 4 design: one private logged heap, protected snapshot handoff, complete writer-fenced CDC intervals, retention pins, exact reconciliation, time-bounded rename, atomic metadata/downstream publication and recoverable retirement. The public stream-table name and logical identity stay stable; physical OID changes. Existing eligibility and PostgreSQL heap semantics stay in force.

This plan does not authorize production implementation or activation. `pg_trickle.full_refresh_strategy = 'locked'` remains the production default, Shadow FULL remains contained, and the original 25M qualification campaign is explicitly out of scope. The frozen-live Phase 4 gate remains separate from the future independent live/candidate advancement in #1845. Stable-view generation and direct-segment-reader experiments stay stopped.

## Baselines and limits

The new research branch starts from verified `origin/main` `f28cef3e04b97fc7bebab8a1a7d5404912882887`. The reassessment at `f2c51ce5bd1608daa199228536ef4c498054620c` is a sibling research commit based on the same main revision. Historical PR #1711 is at `59ef6e266af9d8a1c6043a964962bbedecf05244`; historical PR #1739 is at `ddba928332f949d290ab38d68f8ea416cdc03c33`. Neither is a baseline to merge or resume.

For any later experimental runtime arm, preserve the ordinary ceilings: 10 progressing rounds, 3 consecutive no-progress rounds, 1,800 seconds, 2 GiB pinned CDC, 5,000,000 signed images, 10,000 pending rows at cutover and 2.5x disk headroom. Preserve correctness and exact multiset equality; source-writer waits attributable to the build below 100 ms during snapshot fencing and zero in later build phases; target-reader cutover wait below 50 ms; zero READ COMMITTED reader errors; and measured unrelated progress. Attribution needs an exact active-build PID match; uncertain waits remain inconclusive. Measure unselected freshness/resource targets and propose them for owner approval; do not invent acceptance limits.

## Approved order

| # | Hypothesis and workload | Baseline/comparison | Gate | Current result |
|---|---|---|---|---|
| 1. Frozen-table schedule | At least one 5,000 net inserts/s schedule fits the unchanged signed-image budget, or the measured frozen-live profile is infeasible. Start at an initially current table; include all five indexes, source lag, replay, insert/update/delete image amplification, overlap and retention. | Two archived 25M bulk-plus-index traces; exact insert-only lower bound and sensitivity at 1K, 2.5K, 5K, 7.5K and 10K events/s with 1.0/1.5/2.0 CDC images per event. No new 25M run. | A credible same-heap schedule fits all unchanged limits. | **FAIL** for both measured frozen-live schedules: 1,174.644–1,299.685 s before replay versus 1,000 s maximum at 5K inserts/s. No alternative schedule has credible evidence. |
| 2. Physical recovery | Every persistent allocation is owned, identifiable, safely reclaimed and idempotently recovered. Tiny isolated fixtures; repeated fault injection at heap, TOAST, indexes, diff allocation, fill, publication, acknowledgement and retirement. | Fresh allocation versus refill of committed empty storage; logical object inventory and physical bytes, including checkpoints/readmission. | Zero unexplained persistent growth, ownership error or correctness deviation before readmission. | **BLOCKED** by 1. |
| 3. Mixed catch-up costs | Shared executor cost can be attributed/reduced without changing heap contract. Start at 20K wide rows, two UNION ALL branches, five indexes and 11,988 images. | Matched unmodified, statistics-only, temporary row-ID index-only and combined arms; inserts and mixed I/U/D, exact oracles, actual plans/loops/visits. | Repeatable whole-round scaling and resources credible within unchanged caps. | **BLOCKED** by 1–2. |
| 4. Sustained convergence | Candidate service exceeds continuous input with shrinking lag/backlog and reaches an exact boundary. Begin at 200K rows with 100K windows, then smallest spill-producing fixture. | At least three order-balanced comparisons, cold/warm; identical input/applied units and active writers. | Repeatable convergence within limits without pauses or correctness/resource violation. | **BLOCKED** by 1–3. |
| 5. Atomic publication and cycles | Exact signed transition publishes atomically and ordinary differential maintenance remains exact. Bounded 20K heaps, 0/1/25/100% change. | Full multiset oracle; concurrent readers/writers/consumers, prepared transactions, DDL, failure/restart/ack loss; then five mixed differential cycles per required consumer. | All publication invariants and five cycles pass; no fallback or unexplained growth. | **BLOCKED** by 1–4. |

## Evidence handling

Use isolated disposable PostgreSQL instances only. Match source revision, server version, image digest, settings, workload and seed across arms; retain exact commands, raw logs, plans, time series, checksums, physical/logical inventories and correctness results. Keep failed, interrupted and inconclusive runs in denominators. Do not promote fixture results to installed-extension proof or a small-scale result to 25M qualification.

Each experiment may begin only after every predecessor passes or an explicit owner decision addresses the remaining uncertainty. A failed gate stops the sequence. Any result that would require a changed workload, resource budget, freshness contract or Phase 6 semantics goes to the owner as a narrow decision request before further dependent work.

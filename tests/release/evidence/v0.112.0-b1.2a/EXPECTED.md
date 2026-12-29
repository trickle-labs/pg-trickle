# B1.2a expected executable witness inventory

This inventory is fixed before implementation expansion. It covers only B1.2a
transactional safety on the existing PR #1889 candidate. It does not claim
execution or qualification.

## Target configurations

- TimescaleDB: PostgreSQL 18.7 with TimescaleDB 2.31.2, 2.32.1, and 2.32.3,
  each on AMD64 and ARM64 (six configurations).
- Native controls: PostgreSQL 18.7 without TimescaleDB on AMD64 and ARM64.
- The native runs execute only shared-CDC, generic atomicity/rollback,
  downstream, and native-retention controls. They never call TimescaleDB APIs.

## T1 — Independent consumers and exact shared CDC ownership (5 cases)

| ID | Executable witness | Required observation |
|---|---|---|
| O1 | Create two real consumers with unequal committed frontiers and independent retention baselines; write identifiable source changes in both-consumed, A-only, and B-pending intervals. | Independent-session typed source/result snapshots; both frontier and baseline values; logical CDC event identities and ordering positions; sentinel/control record identity. |
| O2 | Remove one complete expired group externally and run protected reconciliation for advanced consumer A. | A matches independent cutoff `EXCEPT ALL` oracle and reports actual action/strategy/certification; B's result/frontier/baseline are unchanged. |
| O3 | Run production cleanup while B still lags. | Every exact CDC event above B's frontier remains; only events at or below the minimum eligible consumer frontier may be removed; sentinel remains. |
| O4 | Reconcile B and run cleanup at the safe boundary. | B reaches its own expected result/frontier without missing or duplicating contributions; events become removable only after B consumes them. |
| O5 | Write further rows and differentially maintain both consumers. | Exact results and successful non-fallback maintenance for both consumers; no stale or duplicated state. |

## T2 — Consumer ordering and mixed recovery dispositions (7 cases)

| ID | Executable witness | Required observation |
|---|---|---|
| C1 | A advanced, B lagging; A's qualified protected reconciliation runs first. | Canonical order-independent ownership assertions from O1–O4. |
| C2 | B advanced, A lagging; B's qualified protected reconciliation runs first. | Same assertions with consumer roles reversed; result independent of names/creation/catalog order. |
| C3 | Lagging consumer initiates protected recovery while the other consumer remains active. | Active consumer state and its required CDC remain valid; no cross-consumer frontier/baseline promotion. |
| C4 | A is retention-qualified while B remains pending ordinary maintenance. | A's certified baseline advances only for A; B's existing baseline/frontier and CDC obligations remain. |
| C5 | A is retention-qualified while B takes ordinary protected recovery. | B may recover ordinary state but cannot inherit A's retention certification or cutoff. |
| C6 | A takes ordinary recovery for the March 2/March 3 `ExpiredRangeRemains` counterexample while B has valid committed retention state. | A matches live-source FULL semantics but fails the cutoff oracle; A's prior retention baseline and B's complete state remain unchanged. |
| C7 | A's reconciliation aborts while B independently completes supported maintenance. | A has no partial committed result/frontier/baseline; B's successful result and frontier commit independently. |

## T3 — Deterministic failure injection (10 cases)

Each case starts from a complete committed snapshot, injects one selected fault
through the real production-internal refresh path, verifies the surfaced
failure and rollback from another session, then retries in a valid transaction
and checks exact recovery and later maintenance.

| ID | Failure boundary | Required observation |
|---|---|---|
| F1 | After advisory observation, before protection acquisition. | No committed refresh action or false certification; retry succeeds. |
| F2 | After protection acquisition. | Correctness state rolls back; transaction-held protection follows PostgreSQL release semantics; retry succeeds. |
| F3 | After authoritative revalidation. | No certified baseline without completed reconstruction; retry revalidates and succeeds. |
| F4 | During result reconstruction. | No partial materialized result or frontier; other consumer's exact CDC remains. |
| F5 | After result writes, before relevant finalization. | Result, frontier, baseline, history completion, and downstream publication roll back atomically. |
| F6 | At actual frontier finalization. | No incorrect durable consumer advancement; other consumer ownership is unchanged. |
| F7a | At the real CDC cleanup eligibility boundary before deletion. | Events still needed by any eligible consumer remain available. |
| F7b | After cleanup work has executed but before its owning transaction commits, where that is the production boundary. | Rollback or independently owned cleanup contract leaves no lost required event; no artificial transaction coupling. |
| F8 | Immediately before retention baseline promotion. | No premature certification or cutoff advancement. |
| F9 | After baseline promotion work and before transaction commit. | Result/frontier/baseline and downstream state are all rolled back together. |

If inspection shows F7b is not a transactional boundary, its witness must
exercise the actual separate cleanup transaction and document that contract.

## T4 — Savepoints, full rollback, timeout, cancellation, and recovery (8 cases)

| ID | Executable witness | Required observation |
|---|---|---|
| R1 | Roll back to a savepoint after protection and authoritative revalidation. | No subtransaction-owned correctness state leaks; lock lifetime follows PostgreSQL savepoint rules. |
| R2 | Roll back to a savepoint after reconstruction has modified the result. | Result/frontier/baseline/CDC/downstream state match the savepoint boundary. |
| R3 | Roll back to a savepoint after reachable finalization work. | No partial frontier, history, certification, or downstream publication survives. |
| R4 | After savepoint rollback, perform a permitted successful operation in the enclosing transaction and commit it. | The valid enclosing operation commits exact state; no test failpoint configuration leaks. |
| R5 | Run successful protected work, roll back the full transaction, inspect all state independently, then retry and perform later maintenance. | Committed correctness state returns to its pre-action snapshot; retry and maintenance pass. |
| R6 | Force a bounded lock timeout while attempting protected reconciliation. | No incorrect state commits, lock release is correct, and later valid maintenance succeeds. |
| R7 | Cancel at a synchronized applicable protected execution boundary. | No partial correctness state, frontier, baseline, or downstream publication; other-consumer CDC survives; later maintenance succeeds. |
| R8 | Abort a transaction following a protected execution error, then recover in a new transaction. | No false certification or partial commit; exact successful recovery follows. |

## T5 — Downstream transactional consistency (5 cases)

| ID | Executable witness | Required observation |
|---|---|---|
| D1 | Successful protected upstream reconciliation followed by downstream maintenance. | Exact upstream/downstream bags, actual frontiers, and committed upstream-to-downstream CDC. |
| D2 | Failed reconciliation. | No committed partial upstream output or downstream CDC/result/frontier. |
| D3 | Savepoint rollback after upstream changes. | Rolled-back upstream changes are not visible to downstream state or CDC. |
| D4 | Full transaction rollback. | Both committed results/frontiers remain at their pre-action values; downstream catch-up is exact after retry. |
| D5 | Successful recovery followed by ordinary differential maintenance. | Exact upstream and downstream results with no missing/duplicate committed contribution. |

## Counts and qualification accounting

| Group | Required logical cases |
|---|---:|
| T1 — Shared CDC ownership | 5 |
| T2 — Consumer ordering | 7 |
| T3 — Failure injection | 10 |
| T4 — Rollback and recovery | 8 |
| T5 — Downstream consistency | 5 |
| **Total** | **35** |

The declared TimescaleDB matrix therefore expects 35 case/configuration
executions for each of six configurations (210). Native controls are the four
applicable executable witnesses (shared CDC ownership, generic rollback and
atomicity, downstream consistency, native retention), each on two
configurations (8). Aggregate planned count: 218 case/configuration
executions, with zero retries and no unexplained exclusions.

This count is an expected inventory, not evidence. A case can be marked passed
only with exact candidate/package provenance, a retained report, and all of its
stated assertions executed.

# Final integrated qualification: v0.112.0 merge-group failures

Snapshot recorded 2027-01-02. This addendum supersedes the earlier queue and delivery snapshots in the parent ledger; it preserves their historical facts and raw failures.

## Integrated candidate lineage

| PR | Actual merge-group candidate and merge commit | Tree | Parent |
|---|---|---|---|
| #2036 | `d89cc40980d09176017375eb5b99ece5aa36113e` | `5299b366f3c40843126f8495972320d8aadedb8e` | #1890 at `3e66fc9fbe8b3956a92b392aed00916bd895291b` |
| #2047 | `ed45249af8a41e6d2642ac360d453bd66964468e` | `0a024c0974e74c89bf40164e835b707b3f8b0eb0` | #2036 at `d89cc40980d09176017375eb5b99ece5aa36113e` |
| #2019 (F4 prerequisite) | `db9937b91bccc10d61cece42dd98b3fe477b61ea` | `a3bb565de5f06b52798b3c7bc5a2b974914c77b2` | #2047 at `ed45249af8a41e6d2642ac360d453bd66964468e` |

Each integrated candidate became its actual squash merge commit; these are not synthetic PR merge commits. Current main at this record is `db9937b91bccc10d61cece42dd98b3fe477b61ea`, tree `a3bb565de5f06b52798b3c7bc5a2b974914c77b2`. The ALLGREEN mandatory queue is enabled and was empty after #2019 merged. PR #2070, the separate pgrx unit-test isolation follow-up, is draft at `d695d97731f623bc16bd539623459313852aeab7`; its earlier candidate is not current-head qualification.

Historical reported candidates remain in `../README.md` and `original-runs/`: #2036 candidate `1fb9227e2200b2d1e4162592a78510c9dc59b402`; combined #2036 + #2047 candidate `1db99e832da897025a6ed2986788c5f89c7e8b79`; earlier #2047 candidate `adaf593e569293a2c1020270740392a768b09e90`. Their parents and workflow reports are retained. The historical base + #2019 control passed F1; #2036 alone failed F1; #2047 alone on then-current main passed F1 but failed F3. No standalone historical-base F1 candidate or historical-base + #2047-alone candidate existed. The newer #2036, #2047, and #2019 integrated candidates all passed the applicable corrected witnesses below.

## Failure inventory and ownership

| ID | Causal finding | Correction and disposition |
|---|---|---|
| F1 | #2036 changed verified-join EXACT selection. The overlap test body ran, refreshes serialized, and durable history recorded `explicit_dml_exact_join` / `graph_join_verified`; the later assertion still required `explicit_dml_reconciled`. The assertion was stale. The failure also occurred in a candidate containing #2047, while #2047 alone on current main passed F1. No unsafe overlap, missing lock, stale result, lost update, or frontier regression was demonstrated. | #2036 corrected the strategy-history oracle and retained the serialization obligation with observable PIDs, transaction IDs, blocking relationships, granted/waiting locks, durable history, frontiers, and exact duplicate-preserving results. No runtime lock change was needed. Commit/cancel/rollback and independent-graph cases remain asserted. |
| F2 | In the original #2047 candidate the test failed before its restart step: the 20-second fixture schedule produced two valid scheduler observations while the assertion expected one. This was a fixture/scheduler observation race, not durable streak loss. | #2068 made same-data-directory restart observation deterministic; #2069 added a one-shot aborted streak-update witness. The correction is independent of #2047 runtime changes. The aborted update is observed and rolled back; the scheduled retry produces exactly one durable increment and one completed history row. |
| F3 | At limit 100, position 53 was followed by the valid non-source receipt `pgtrickle:non-source:957:54` (an earlier rerun observed another XID). The old test expected a journal row at that position and omitted valid non-source records from its model. Receipt order, committed transaction membership, and checked-LSN bounds were not shown defective. | #2047 corrected the oracle to assert the complete ordered sequence, exact transaction membership and flags, and receipt/acknowledgement/decoder/slot high-water bounds. It did not skip non-source records or weaken transaction completeness. |
| F4 | The 0.111 archive SQL and supported 0.110→0.111 upgrade path omitted `pgtrickle.idx_hist_pgt_completed_full`, although fresh-install and deferred 0.111→0.112 catalog definitions required it. This is an extension catalog lifecycle defect, not OID remapping or a fixture problem. | #2019 added the matching partial index to the authoritative 0.111 archive and 0.110→0.111 migration. The package version and direct-upgrade floor did not change. Fresh install, upgrade, dump/restore, and OID-shifted DAG witnesses pass. |

Ownership/dependency: F1 → #2036; F3 → #2047 after #2036; F4 → prerequisite #2019 after #2047; F2 → #2068/#2069, already merged before the final candidate sequence. The correction ownership did not change #2033.

## Exact integrated results

| Candidate | Required merge-group checks | Sensitive installed-extension shards | Relevant test bodies |
|---|---|---|---|
| #2036 `d89cc409...` | CI [53295572780](https://github.com/trickle-labs/pg-trickle/actions/runs/53295572780) passed, including `PR correctness` job `165066582978`; pgvector [53295572777](https://github.com/trickle-labs/pg-trickle/actions/runs/53295572777) passed. | Shard 1 604/604; shard 2 516/516; 1,120 total, zero failures, errors, skips, or flaky reruns. | Graph overlap, FUSE restart, WAL receipt, and OID-shifted dump/restore executed and passed. |
| #2047 `ed45249...` | CI [53296555139](https://github.com/trickle-labs/pg-trickle/actions/runs/53296555139) passed, including required PR correctness; pgvector [53296554947](https://github.com/trickle-labs/pg-trickle/actions/runs/53296554947) passed. | Shard 1 572/572; shard 2 516/516; 1,088 total, zero failures, errors, skips, or flaky reruns. | FUSE restart, WAL receipt at small limits, OID-shifted dump/restore, and graph overlap executed and passed. |
| #2019 `db9937b...` | CI [53301460350](https://github.com/trickle-labs/pg-trickle/actions/runs/53301460350) passed, including required PR correctness; pgvector [53301460422](https://github.com/trickle-labs/pg-trickle/actions/runs/53301460422) passed. | Shard 1 604/604; shard 2 516/516; 1,120 total, zero failures, errors, skips, or flaky reruns. | OID-shifted dump/restore passed in shard 1. Shipping-image upgrade and release/catalog contracts passed in CI. |

The test reports retain every invocation's command, selection, exit code, counts, JUnit, and metadata. Hosted sensitive E2E used the candidate-bound Linux AMD64 PostgreSQL 18.6 package, extension version 0.111.0. For #2036, package payload digest was `cee76bf5da50f8788d6259175ac844f88c976b3eae7bf0a9bcd6726b85c6ba1e`, and installed `pg_trickle.so` SHA-256 was `132b859dce6d895a5b5eb95b72e5ef68689f68dcae24bec9f9f3bbbbf4967883`. The integrated #2047 package had the same runtime and library digests. For #2019, payload digest was `7549dcefbde0c7a8faf2e1d06b81b77b4dd5c8d5c63956bae8e8f5bd6b828c71`, installed library SHA-256 `e6ed83078b11d5198420fd2f0329949d9476101feb3cd830bb401baba1850124`, PostgreSQL 18.6, Linux AMD64. Candidate provenance and installed-payload attestations are copied beside each run's reports.

Focused installed-extension witnesses also used PostgreSQL 18.7 on Linux AMD64 and ARM64. F1 overlap and wait/rollback/cancel witnesses passed on both architectures; the corrected F2 restart and rollback, F3 receipt, and F4 fresh-install/restore/upgrade witnesses passed with zero retries. Repeated witnesses retain all attempts and raw output in the parent ledger's `local-witnesses/`. The final F1 PR S1 result was 40.99350165318252 cases/min over 300 admissions, above the authorized 35/min merge floor and 40/min release floor; the separate raw 60/min target was not reached. No F1 runtime lock-path change was introduced.

## Post-merge state and residual checks

#2047 main-push CI [53304373887](https://github.com/trickle-labs/pg-trickle/actions/runs/53304373887), lint, dev image, unsafe inventory, Semgrep, and secret scanning passed. Its separate Coverage workflow [53304373676](https://github.com/trickle-labs/pg-trickle/actions/runs/53304373676) failed at `config::tests::test_refresh_profile_defaults_to_off`: 2,899 passed, one failed, zero ignored; pgrx panicked that PostgreSQL FFI may not be called from multiple threads. This same harness failure occurred after #2033 and #2069 and is separate from F1–F4. Draft #2070 tracks test isolation; it has not qualified at its current head.

The main-push CI started after #2019 merged at db9937. At the 2027-01-02 14:47 UTC poll, integration and the INTERSECT packaged semantic mutants had passed; the E2E smoke test was running; unit tests were running; benchmarks, dbt getting-started, and light-E2E packaging were queued. The separate Coverage workflow failed in the same one-unit-test pgrx FFI case; its E2E coverage job was skipped. The main development image workflow completed successfully on AMD64 and ARM64. Do not treat pending post-merge jobs as passed. #2036's main-push CI was cancelled after #2047 advanced main; the exact #2036 merge-group candidate itself passed all required integrated gates. #2047's post-merge CI completed successfully. Main-push follow-up status is revision-bound by the run links above and is not a substitute for integrated qualification.

#2033 remained unchanged. It passed its own integrated CI and pgvector qualification before these candidates; no failing #2036/#2047 candidate contained #2033. The owner was informed of the cause split, queue state, and separation of the coverage-harness issue. #2033's queue was unblocked and empty after #2019; it did not need source changes for these failures.

The active queue is healthy and empty at this snapshot. #2036, #2047, #2019, #2068, and #2069 are merged. #2070 remains a draft. The ALLGREEN merge queue and required integrated-candidate proof were not bypassed.

## Final evidence-record preflight

This addendum was checked on base `db9937b91bccc10d61cece42dd98b3fe477b61ea`; the evidence-record commit is `aab77fef62549784ab3b3954860ab6abdcbc82ce`.

| Command | Result |
|---|---|
| `just fmt` | Passed. |
| `PATH=/private/tmp/py312bin:$PATH just lint` | Passed; no project warnings. Five compiler warnings came from PostgreSQL headers included by pgrx. |
| `PATH=/private/tmp/py312bin:$PATH just check-docs-drift` | Passed; generated GUC and SQL API catalogs match source. |
| `PATH=/private/tmp/py312bin:/Users/grove/.local/bin:$PATH python3 -m unittest discover -s scripts -p 'test_*.py'` | Passed: 697 tests, 4 skipped. |
| `python3 scripts/ci_pr_suite.py --list` | Passed; no E2E target was added. |
| `git diff --check` | Passed. |
| `shasum -a 256 -c final-integrated/SHA256SUMS` | Passed for all 183 listed files. |

The first script-discovery attempt used the system Python 3.9 and failed with 6 failures and 1 error, including a missing `tomllib` module and macOS `/dev/fd: Operation not permitted`. It was not counted as passing. The final Python 3.12 run outside the sandbox completed with the result above. The evidence PR changes only Markdown and captured JSON/XML/text reports, so runtime, DVM, integration, and E2E commands were not applicable on that PR branch.

## Evidence index and limitations

- `2036-d89/`, `2047-ed452/`, and `2019-db9937/` contain both full sensitive-shard reports, including per-invocation JUnit and metadata.
- Each candidate directory contains `candidate-provenance.json` and `installed-payload-attestation.json`.
- Repetition logs and summaries for the exact #2036 and #2019 final witnesses are under each candidate's `repetition/`.
- `SHA256SUMS` hashes every file in this addendum's evidence directories.
- The parent ledger's `original-runs/` keeps all four original semantic failures and earlier failed attempts; no original report was replaced.
- The prior README snapshots are retained as written. This addendum is their final integrated-state update.

Remaining limits: frozen v0.112.0 release-package qualification was not run; the integrated development package was 0.111.0. Historical clean-base and historical-base + #2047-alone candidates were unavailable. The broad release, compatibility, and post-merge matrices outside the exact runs linked here are not claimed as passed. Public hypertable TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal remain disabled.

# Stable-OID publication feasibility

Date: 2026-12-17

Branch base: `49d81b35cb27a5ee7a32e6059e49ffcf7e9588e3`

E2E image: `pg_trickle_e2e:latest`, image ID `sha256:b2b564f30697f9a88565399232e94f253ac3931cc2bd0990927fb8d5c05b2c2a`, `linux/amd64`, PostgreSQL 18.7.

This is an isolated SQL prototype of in-place MVCC publication. It does not call a Shadow FULL API and does not change runtime dispatch. Main's merged #1721 containment gate remains intact. The E2E image was rebuilt directly from this checkout after the timer-only `shadow_cutover.rs` instrumentation change; the bounded test harness was compiled from the current working tree. Ordinary locked FULL stream-table creation supplies the test source window and expected result; direct SQL applies the measured publication transaction.

## Result

Stable-OID DML behaved correctly for ordinary readers in this fixture: short READ COMMITTED queries completed with no errors, a retained REPEATABLE READ transaction continued to see the old row, and a statement spanning commit returned its old snapshot. Stable publication retained the original relation OID and its two real downstream stream tables consumed the signed `changes_pgt_<id>` rows to exact expected results, advancing their frontiers independently.

That read-availability benefit does not make the current prototype suitable for production. It bypasses refresh-scoped output-delta capture hooks, does not establish external output-delta consumer behavior, and applies wide row changes while maintaining every live index. Moderate and dense windows had high transaction time and WAL. Stable-OID should remain research-only until those correctness and resource obligations have a production integration and review.

## Fixture and correctness

The dedicated PostgreSQL container held 20,000 source rows projected through the two-branch keyed `UNION ALL` topology, 61 output columns, 52 nonrepeating text payload columns, the engine-owned `row_probe_v1(__pgt_row_id)` index, and the four #1612 reporting indexes. Two actual downstream stream tables were attached to the stable live relation. All workloads used the same current source contents and candidate frontier for the paired stable and rename publication transactions. The cases were run sequentially, twice each, with warm storage; they therefore include realistic accumulated update and vacuum history, rather than resetting to a pristine heap between observations.

The final test passed exact binary row-image comparisons for the full live relation, signed diff, delete preimages, and rollback state. It also verified unique identities, the complete source frontier, correct D/I counts, pending source CDC beyond the published frontier, unchanged OID on in-place apply, changed OID on rename, and exact results in both downstream stream tables. A separate installed-extension test passed duplicate multiplicity and `float8` negative-zero/positive-zero comparisons using `record_send` and occurrence-ranked deletes.

For the first sparse case, a failure after buffer append and live DML rolled the whole transaction back. The original catalog frontier and relation OID remained unchanged, the buffer row count was unchanged, and the full live image multiset still matched the untouched rename copy. A successful publication followed. Ordinary user DML against the stream table remained rejected by its existing guard.

The actual engine identity index is an expression index on `row_probe_v1(__pgt_row_id)`. The preimage lookup and delete join use that indexable hash predicate and also compare raw `bytea` identities, so a hash collision cannot match a different row. This avoided the earlier prototype's repeated wide scans under raw identity equality.

## Matched transaction and storage measurements

The table below reports each stable-OID publication transaction against the paired rename cutover transaction. Source reconstruction is common to both and is not included. Signed-diff materialization and rename candidate copying are measured separately. Times are milliseconds; WAL figures are database-level LSN deltas in bytes from the isolated test database, not worker-attributed measurements.

| Window | Signed images | Stable publication work ms (rep 1 / 2) | Rename cutover ms (rep 1 / 2) | Rename candidate copy/index build ms (rep 1 / 2) | Stable WAL bytes (rep 1 / 2) | Rename candidate build WAL bytes (rep 1 / 2) | Rename cutover WAL bytes (rep 1 / 2) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Sparse, 200 rows changed | 400 | 394 / 285 | 108 / 105 | 5,557 / 5,973 | 10,575,008 / 15,370,408 | 283,705,128 / 360,649,336 | 5,571,040 / 45,206,464 |
| Moderate, 2,000 rows changed | 4,002 / 4,000 | 4,494 / 2,846 | 1,035 / 1,044 | 5,827 / 5,831 | 128,390,384 / 150,990,240 | 284,767,312 / 336,533,208 | 59,656,016 / 72,056,656 |
| Dense, 20,000 rows changed | 40,000 | 25,966 / 25,772 | 10,552 / 10,609 | 5,881 / 7,315 | 1,323,450,800 / 1,255,181,744 | 284,074,128 / 284,019,528 | 616,811,088 / 616,919,672 |

The moderate first window contains two additional signed images from the source writer deliberately committed after the preceding complete window. The next window consumed those images, confirming the previous frontier did not absorb the concurrent write.

The candidate-build timer covers dropping the prior candidate, creating a fully indexed relation with `LIKE ... INCLUDING ALL`, and copying the already staged expected rows into it. It is not a full Shadow FULL build measurement. The rename cutover timer starts after that preparation and ends at commit, before reader tasks are stopped. Stable publication work includes identity validation, output-buffer append, live DML, frontier write, and commit. The first sparse stable sample also includes setup for the concurrent source writer and spanning reader; it reports raw wall time separately and subtracts the measured 35.78 ms synchronization wait. The stable lock-held precommit field likewise reports wait-adjusted work time and raw wall duration. The short-query latency measurements include SQLx pool acquisition. The binary signed-diff CTAS is timed separately: stable / rename measured 7.491 / 7.405 seconds and 7.594 / 7.676 seconds for sparse; 7.941 / 8.162 and 8.431 / 8.224 seconds for moderate; and 16.793 / 17.345 and 16.731 / 18.031 seconds for dense.

Per-phase publication timings were measured independently. In sparse / moderate / dense order, stable buffer append took 100–104 / 997–1,004 / 10,675–11,203 ms; live DELETE+INSERT took 90–101 / 915–944 / 9,381–9,639 ms; and commit took 1.4–2.4 / 0.9–3.5 / 2.1–4.4 ms. Stable `SHARE ROW EXCLUSIVE` acquisition was 0.38–0.42 ms sparse, 0.30 ms–1.01 s moderate, and about 1.01 s dense. The cause of the longer waits was not isolated; autovacuum and other database activity were present. Rename `ACCESS EXCLUSIVE` acquisition was 1.8–5.2 ms sparse, 1.5–5.5 ms moderate, and 0.30–0.33 ms dense. Rename lock hold was about 100 ms sparse, 1.03 s moderate, and 10.55–10.60 s dense; stable lock hold before commit, with the injected pause removed from the work metric, was 0.28–0.39 s sparse, 2.84–3.48 s moderate, and 24.76–24.95 s dense.

Three polling READ COMMITTED readers were active around every rename cutover and the first sparse stable publication. Each path had zero reader errors, and observed results were always exactly the old or new value. Stable publication recorded 52 queries started during its first sparse transaction (221 queries total; maximum client latency 26.1 ms); rename recorded three to five overlapping queries per cutover, with maximum latency 126.7–157.4 ms sparse, 1.060–1.061 s moderate, and 10.62–10.68 s dense. This indicates rename's `ACCESS EXCLUSIVE` lock delays in-flight short queries for nearly the cutover duration as the signed diff grows. Stable-OID moderate and dense reader latency was not sampled. A retained REPEATABLE READ transaction saw the old stable-OID version after commit, and a single RC query deliberately spanning the commit returned its pre-commit snapshot. The separate retained-reader rename `NOWAIT` probe failed with SQLSTATE `55P03` after 3.71 ms; this is a conflict probe, not a retry/deadline measurement.

Executor temp-file writes during the publication transactions were zero in every measured case. The explicit signed-diff temp relations were 4.53 MB sparse, approximately 43.0 MB moderate, and approximately 428.6 MB dense. These relation sizes and their construction time are common analysis work in this prototype; they are not temp-file spill. The per-transaction `pg_stat_database.temp_bytes` counters are sampled immediately around each publication transaction and exclude the later multiset oracle.

Stable publication WAL grows sharply with changed-row density because it writes the wide signed output and rewrites the live heap and indexes. At 20,000 changed rows the stable transaction generated 1.255–1.323 GB of database WAL versus 0.617 GB for the rename cutover. Candidate copying added about 0.284 GB in this 20K-row clone fixture. The WAL values are isolated-container database LSN deltas, not backend-attributed; autovacuum and source writes can contribute. These are bounded measurements, not a full-scale resource projection.

The stable relation measured 219.6 MB before publication and 657.4 MB after the six sequential cases. Across the windows, the main heap measured 41.8–91.3 MB and indexes 3.19–6.54 MB; rename replacement candidates measured a 40.96 MB heap and 3.36–3.55 MB of indexes. Total relation size also includes TOAST storage. Post-window dead-tuple estimates were 200 / 22,401 after sparse, 2,201 / 24,401 after moderate, and 22,201 / 22,200 after dense. The relation was subject to autovacuum between cases.

On the first sparse publication, an ordinary `VACUUM` while the RR snapshot remained open reported 400 dead tuples; after releasing the snapshot and vacuuming again it reported 200. Total relation size stayed at 221,716,480 bytes in both samples. These are `pg_stat_user_tables.n_dead_tup` estimates, were recorded rather than asserted, and do not prove exact tuple reclamation; ordinary VACUUM also does not shrink the relation file. The result is consistent with a retained snapshot delaying cleanup of some old versions, while confirming no physical shrink in this fixture.

The 61-column delta and DML writes also retain the four reporting indexes. The engine row-ID index is used for exact deletes. No index was disabled. The in-place relation grew through repeated changes even as autovacuum ran; stable-OID does not remove storage churn, it moves it onto the live relation.

## Gaps and production contract

The prototype manually appends D/I rows to the real `changes_pgt_<id>` table and then refreshes two normal downstream stream tables. Both children produced exact binary results, and child B's frontier remained unchanged when only child A refreshed.

This does **not** exercise external output-delta consumers. Their publication runs through refresh-scoped `begin_capture`/`finalize` hooks that create retained batches and payload rows. The SQL prototype does not call those hooks. A production in-place path must publish through those existing hooks in the same transaction; directly mutating the table and `changes_pgt` alone would leave external consumers without their required batch. Consumer-specific frontiers, retention/compaction, and output capture therefore remain correctness prerequisites, not optional follow-up work.

The test does not exercise process crash/cancellation recovery, long-duration retained-reader vacuum delay, exact dead-tuple reclamation, or the real production rename dependency/ownership/catalog transaction. Its rename control models the lock and transactional OID replacement with SQL rename; it is not the production cutover routine. The full-source candidate oracle uses the ordinary locked FULL path and is deliberately outside the Shadow FULL containment gate.

## Containment and next increment

`origin/main` was refreshed to `5dcc0745e7ac8f653e05e1a2017cb7f65fee0427`; the draft branch is 40 commits ahead and 8 behind, with merge base `c28fcb4b47c3ea8effcd515c0fe4fa4c57d50c1a`. Main's #1721 gate returns `true` unconditionally and guards API refresh, scheduler dispatch, shadow build, and cutover entry points. The draft branch predates that gate and does not contain those guards. I did not rebase the experimental runtime across this boundary or alter the gate. Integrating the draft runtime therefore needs a maintainer decision about its containment status.

The bounded research test remains within the containment policy: it creates ordinary locked FULL stream tables for the source boundary and expected query result, then exercises publication through direct SQL. It does not call a Shadow FULL API or worker and adds no runtime dispatch. No gate was weakened or bypassed.

The smallest safe next step is a design-reviewed internal publication transaction that calls the existing output capture hooks, preserves downstream retention and independent frontiers, and rolls back on all failure paths. First bound it to sparse diffs and test cancellation, retained-reader reclamation, autovacuum lock interaction, and external consumer batches. Keep rename as fallback. Do not enable dispatch or claim qualification from this 20K-row fixture.

## Scoped independent review

An independent static review examined the SPI lock-timeout retry change from `48779bb` and the rename timing instrumentation. It confirmed each failed transaction is aborted before retry, retries share one monotonic deadline, and the original nonretryable failure is preserved. The timer now starts after owner/user metadata lookup; `rename_swap_us` still includes optional owner-transfer SQL. The reviewer found no correctness issue in the final exact row-image oracle or rollback checks. It also verified the VACUUM probes run only after publication commit, the retained-reader vacuum precedes RR release, the second vacuum follows release and reader-task shutdown, and the WAL endpoint precedes both vacuums. It did not rerun the E2E. The reviewer notes that vacuum statistics are recorded, not asserted, so they are observational. Remaining metric limitations are called out above: SQLx reader latency includes pool acquisition, stable publication time includes connection/task setup for the concurrent source writer and spanning read, and the candidate timer measures only the already staged relation copy/index build.

Stable-OID addresses live relation lock compatibility; it does not remove synchronous signed-image copying. The prior bounded copy measurements in [publication follow-up](publication-follow-up-2026-12-17.md) remain a separate design problem. Immutable signed segments would still be needed to eliminate that copy, with an atomic manifest, per-consumer retention and recovery semantics; they do not replace a live-publication strategy.

## Reproduction and checks

```sh
just build-e2e-image
rtk bypass cargo test --features pg18 --test e2e_stable_oid_publication \
  test_stable_oid_publication_bounded_mvcc_and_resource_prototype \
  -- --nocapture --test-threads=1
rtk bypass cargo test --features pg18 --test e2e_stable_oid_publication \
  test_stable_oid_publication_duplicate_and_representation_sensitive_images \
  -- --nocapture --test-threads=1
PATH=/opt/homebrew/bin:$PATH just lint
python3 scripts/ci_pr_suite.py --list
```

`just fmt`, `PATH=/opt/homebrew/bin:$PATH just lint`, `just test-unit` (2,835 passed), `cargo test --features pg18 --test e2e_stable_oid_publication --no-run`, and `python3 scripts/ci_pr_suite.py --list` passed. The first sandboxed `just test-unit` attempt denied local socket binding in five metrics-server tests; the host-permission rerun passed. The final bounded MVCC/resource test passed in 749.02 seconds; the duplicate/representation test passed in 3.77 seconds on the image above. The bounded test exercises 20K base rows and up to 20K updates / 40K signed images per case, with one test active. An earlier remeasurement attempt without the explicit overlap synchronization failed the spanning-statement old-snapshot assertion because the query began after commit; the test wait was restored, measured separately, and the final run passed.

`PATH=/opt/homebrew/bin:$PATH python3 -m unittest discover -s scripts -p 'test_*.py'` ran 410 tests and ended with 5 failures, 1 error, and 1 skipped. The failures were in unrelated script/harness tests; observed macOS sandbox restrictions included denied `ps` and `/dev/fd` access. The first attempt with system Python 3.9 was incompatible with repository scripts using Python 3.10+ syntax and `tomllib`. The script suite is therefore not passing evidence for this branch. No 25M run or production Shadow FULL dispatch was performed. The initial `just lint` with macOS `/bin/bash` 3.2 failed because that shell lacks `mapfile`; Homebrew Bash 5.3 passed the complete lint checks.

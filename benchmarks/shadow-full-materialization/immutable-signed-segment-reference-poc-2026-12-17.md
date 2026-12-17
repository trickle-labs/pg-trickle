# Immutable signed-segment reference publication PoC

Date: 2026-12-17  
Branch: `codex/1561-phase4-availability-harness`  
Base: `e5dcb5f0a10b441b0ba2621e6df80c59d2416701`  
Scope: test-only PostgreSQL proof; no production dispatch or configuration changes.

## Result

The PoC demonstrates that a logged, CDC-shaped signed-image relation can be made visible to ordinary downstream stream-table refreshes by attaching it to the existing CDC relation and committing a manifest plus source frontier in one transaction. At the publication boundary the reference path inserted **0** rows into the CDC parent heap; the matched copy path inserted 400 61-column signed rows and grew its CDC relation by 4.34–4.39 MB. The segment's heap and TOAST heap remained 3,891,200 bytes before publication, after publication, and while retained. Exact segment contents, live stream contents, and downstream projected row multisets matched their oracles.

This is a **mechanics PoC, not an integration of the production Phase 3.5 relation**. Production `execute_shadow_diff_staging` creates a logged private `__pgt_shadow_diff_<pgt_id>_<generation>` table containing `action`, `__pgt_row_id`, and projection columns. The later cutover currently copies those rows into `changes_pgt_<id>`, adds the CDC LSN/XID/time metadata, then drops the private table (`src/refresh/shadow_cutover.rs`, staging around lines 183–220 and publication around 995–1014). The test instead creates the logged segment with a CDC-compatible schema before materializing the signed rows. It proves the no-copy publication and downstream-inheritance mechanics if the stage producer supplies that schema; it does not prove the current private relation can be attached without an adapter.

**Decision:** GO only for a source-accurate, test-only follow-up that adapts the actual Phase 3.5 stage schema and proves its lifetime/metadata contract. NO-GO for production integration or broad segment development until that stage-boundary gap, upstream window fencing, and cleanup coordination are resolved. The bounded measurements show publication-copy work was removed, but they do not establish a complete-round benefit including consumer reads.

## Containment and test protocol

The new E2E code does not call Shadow FULL API or worker entry points. It creates ordinary stream tables using normal FULL refresh to establish an expected relation, then performs publication through test SQL. It does not weaken or bypass the #1721 containment boundary. Production defaults, dispatch, qualification limits, and signed-diff semantics are unchanged.

`test_shadow_signed_segment_small_atomic_reference_and_recovery` uses 32 rows and four signed images. It injects failures before and after manifest insertion and verifies that live contents, frontier, manifest visibility, inheritance, and staged segment rows roll back. It retries the same generation, crashes PostgreSQL with `SIGKILL` after commit, restarts it, and compares sorted binary `record_send(ROW(action, row_id, all 61 values))` images byte-for-byte. Two independent downstream stream tables are used; one remains paused while the other advances. Cleanup refuses while either frontier lags, then reclaims the matching generation after both advance. A later ordinary DIFFERENTIAL refresh matches the source oracle.

`test_shadow_signed_segment_20k_topology_bounded_comparison` uses two 20,000-row live streams, the 61-column two-source `UNION ALL` projection, 52 wide payload columns, and all four reporting indexes. Each repetition changes 200 keys and stages 400 signed images. It compares copy and reference paths in alternating publication order, applies the same exact delete-preimage check and `SHARE ROW EXCLUSIVE` locks to both, counterbalances downstream consumer refresh order, compares exact full live rows and downstream projected rows with `EXCEPT ALL`, and verifies generation reclamation. No full-scale workload was run.

The transaction lock covers the published live relation and its output CDC relation. It does not freeze the upstream CDC relations represented by the candidate frontier, and no concurrent source-writer case is exercised. The candidate frontier is taken from a separate normal FULL expected stream. Therefore this test is not evidence that production's complete upstream capture window is fenced.

## Small correctness result

Installed-extension test command:

```sh
PATH=/opt/homebrew/bin:$PATH PGS_E2E_IMAGE=pg_trickle_e2e:latest \
  scripts/run_e2e_tests.sh --test e2e_stable_oid_publication \
  test_shadow_signed_segment_small_atomic_reference_and_recovery \
  --retries 0 --no-fail-fast --no-capture
```

Result: 1 passed, 6 skipped, 7.521 seconds. The observed reference publication was 8,352 µs. The segment contained 4 images; its initial total size was 98,304 bytes, payload heap plus TOAST heap was 40,960 bytes, and total relation/index/auxiliary storage after restart and consumer activity was 122,880 bytes. Payload heap bytes and exact binary images stayed unchanged. The 24 KiB total-storage increase was not isolated to a specific relation component, so it is not attributed to payload copying.

## Matched 20K publication and consumer results

The final installed-extension run passed in 142.765 seconds (1 passed, 6 skipped). Each pair used the same 400 signed images and the same preimage check. The second repetition encountered approximately one second of table-lock wait in both paths; that wait was not isolated to a cause. The per-phase measurements make the shared wait visible rather than attributing it to segment publication.

Times below are milliseconds. “Copy” inserts the signed images into the CDC parent; “Reference” attaches the already materialized segment and records its manifest.

| Repetition | Path | Publication | Publication lock | Preimage check | CDC payload copy | Live DML | Catalog/manifest | Frontier | Commit | Cluster LSN delta |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Copy | 256.200 | 1.331 | 58.283 | 97.373 | 91.686 | 0 | 1.953 | 4.353 | 12,584,320 B |
| 1 | Reference | 165.399 | 1.176 | 61.184 | 0 | 87.729 | 10.848 | 0.655 | 3.068 | 7,012,976 B |
| 2 | Reference | 1,181.955 | 1,009.738 | 76.446 | 0 | 86.788 | 4.619 | 0.606 | 3.028 | 9,103,680 B |
| 2 | Copy | 1,281.830 | 1,013.295 | 76.756 | 99.370 | 87.492 | 0 | 0.853 | 3.525 | 28,788,816 B |

Reference publication was 90.8 ms faster in repetition 1 and 99.9 ms faster in repetition 2. Both lock measurements were about 1 ms in repetition 1; both paths waited about 1.0 s for publication locks in repetition 2, and the cause was not isolated. Excluding measured publication-lock time, reference publication averaged about 168 ms versus 262 ms for copy. The two repetitions show the expected removal of a roughly 97–99 ms wide CDC append on this fixture. They do not establish full-scale throughput or a 25M-scale resource profile.

The LSN deltas are **cluster-wide WAL distances inside an isolated test container**, not backend-attributed WAL or physical-device bytes. They were lower for reference in both observations, but background database activity contributes. No `pg_stat_io` or OS write accounting was collected.

| Storage / read observation | Repetition 1 | Repetition 2 |
|---|---:|---:|
| Segment total relation storage retained until both frontiers | 4,423,680 B | 4,423,680 B |
| Segment payload heap + TOAST heap, before / after publication | 3,891,200 / 3,891,200 B | 3,891,200 / 3,891,200 B |
| Reference rows inserted into CDC parent heap | 0 | 0 |
| Copy rows inserted into CDC parent heap | 400 | 400 |
| Copy CDC relation growth | 4,390,912 B | 4,341,760 B |
| Reference consumers A / B refresh time | 273.113 / 552.873 ms | 209.524 / 207.982 ms |
| Copy consumers A / B refresh time | 208.471 / 208.165 ms | 253.698 / 208.552 ms |

Consumer timings are noisy: reference consumer B took 553 ms in one repetition; the other reference reads were 208–273 ms. Counterbalanced across the two repetitions, reference publication plus both downstream refreshes took 991 and 1,599 ms; copy took 673 and 1,744 ms. The two-pair mean was 1,295 ms reference versus 1,208 ms copy, with the first reference consumer outlier dominating the difference. With only two repetitions, these observations do not establish that inheritance reads are cost-neutral or that the complete round is faster. Reference publication is faster, but a complete-round improvement was not demonstrated. The test retains about 4.42 MB per generation until both consumer frontiers advance.

## External output-delta consumer contract

External output-delta consumers must keep the existing typed `delta_relation` interface. `register_output_delta_consumer` and `validate_output_delta_consumer` return the stable relation name in `pgtrickle_changes`; `ensure_payload` creates it with `batch_token`, `ordinal`, `action`, `row_identity`, typed projection columns, and a `(batch_token, ordinal)` primary key. The common refresh finalizer validates exact signed output, inserts each event into this relation, commits the batch and log head, and prunes only through the minimum acknowledgement among ACTIVE/PAUSED consumers (`src/api/output_delta.rs`, `ensure_payload`, `finalize`, and `prune`).

The PoC does not call those hooks and does not replace their typed relation. Supporting segment-backed output deltas would need an explicit storage adapter behind that API (or a versioned reader interface) that preserves contiguous tokens and ordinals, exact typed values and row identities, each consumer's independent acknowledgement, paused-consumer retention, resnapshot/invalidation behavior, and transactional batch/head publication. Merely returning a segment relation name or bypassing `finalize` would silently change the existing contract and is out of scope.

## Cleanup and recovery limits

The test manifest is logged and publication's live DML, inheritance attachment, manifest row, and source frontier update commit atomically. The test-only reaper checks all currently registered deferred consumers, segment OID and generation tag, detaches and drops only after both child frontiers pass, and leaves a RECLAIMED manifest tombstone. The tests exercise sequential retention and hard-restart recovery.

This reaper is not production-safe cleanup: it does not coordinate with concurrent consumer registration/frontier reset through the production retention lock, and it does not revalidate the relation OID while holding a lock through detach/drop. A production implementation must close both races and handle orphaned generations after cancellation/crash before deleting a retained segment.

## Independent review, checks, and reproduction

Independent read-only review recommended retaining the test-only inheritance/reference PoC, while explicitly rejecting claims of production Phase 3.5 integration, complete upstream window fencing, or race-safe production cleanup. The reviewer confirmed the final copy control uses the same preimage validator and publication locks, and that the child oracle compares the child query's full projection with multiset semantics.

E2E image: `pg_trickle_e2e:latest`, `sha256:64fa271896e24b612344b99dd84b3622c1cbc993878d0a0b76719aa0c323844a`, `linux/amd64`. The extension payload was built from the unchanged runtime at base `e5dcb5f0`; the E2E test binary was compiled from this checkout. No hosted CI matrix, 25M workload, production dispatch, or production configuration change was run.

Checks passed: `just fmt`; `PATH=/opt/homebrew/bin:$PATH just lint`; `just test-unit` (2,835 passed); `PATH=/opt/homebrew/bin:$PATH python3 -m unittest discover -s scripts -p 'test_*.py'` (410 passed, 1 skipped); `python3 scripts/ci_pr_suite.py --list` (includes `e2e_stable_oid_publication`); the targeted small E2E; and the targeted 20K comparison. The first sandboxed unit/script test attempts hit denied local sockets, `ps`, and `/dev/fd`; the host-permission reruns passed.

The 20K command was:

```sh
PATH=/opt/homebrew/bin:$PATH PGS_E2E_IMAGE=pg_trickle_e2e:latest \
  scripts/run_e2e_tests.sh --test e2e_stable_oid_publication \
  test_shadow_signed_segment_20k_topology_bounded_comparison \
  --retries 0 --no-fail-fast --no-capture
```

# Immutable signed-segment reference publication PoC

Date: 2026-12-17  
Branch: `codex/1561-phase4-availability-harness`  
Original PoC base: `e5dcb5f0a10b441b0ba2621e6df80c59d2416701`

Source-accurate implementation commit: `fffc621807f5c88a8dc7a952b803f9e0f81027da`
Scope: test-only PostgreSQL proof; no production dispatch or configuration changes.

## Source-accurate Phase 3.5 follow-up at `fffc621`

The follow-up now invokes the real `execute_shadow_diff_staging` through the feature-gated, superuser-only `e2e_stage_shadow_diff` test hook. The production Phase 3.5 relation remains unchanged: it is logged and contains `action CHAR(1)`, `__pgt_row_id BYTEA`, and the stream's typed projection columns. It does not contain the CDC envelope (`change_id BIGSERIAL`, `lsn PG_LSN`, `source_xid XID`, `source_commit_at TIMESTAMPTZ`, or `__pgt_trace_context TEXT`). The existing stream-table CDC parent has those metadata fields plus the exact same action, identity, and projection types, and its normal `(lsn, row_probe_v1(__pgt_row_id), change_id) INCLUDE (action)` index. The stage relation is not itself a CDC table and is not attached to or inherited by the parent.

The selected prototype is a manifest-backed internal CDC reader view over the parent and the actual Phase 3.5 relation. Publication fills in the CDC envelope from one logged manifest row: the publication LSN, published timestamp, parent OID, Phase 3.5 relation OID/name, build/generation IDs, image count, and old/new frontiers. A separate logged metadata table maps each immutable segment row offset to its actual sequence-generated `change_id`; this preserves unique CDC identities without assuming that sequence values are contiguous or serializing unrelated sequence users. The reader view joins that map and reads staged image tuples directly. It leaves Phase 3.5's generator and relation schema unchanged, so it is smaller and less invasive than changing the production generator to emit CDC-shaped rows. Feature-gated internal-reader seams cover frontier snapshots, the no-data probe, DeltaStage input, full-refresh snapshots, and append-only action checks. The default release path still reads the ordinary physical CDC parent. #1721 containment and Shadow FULL production dispatch are unchanged.

The internal consumer still copies the selected CDC window into its existing temporary `DeltaStage` relation. This proof removes the separate Phase 4 payload insert into the durable CDC parent; it does **not** remove DeltaStage's full-width temporary materialization. The temporary stage row count and bytes are measured so this distinction remains explicit. It also does not prove a total zero-copy refresh.

The 32-row correctness test exercises the real Phase 3.5 worker with a complete candidate frontier, including a source write committed while staging is held at the actual insertion barrier. The later source write remains above the published frontier. It verifies rejection of stale frontiers and mismatched stage OIDs, pre-manifest and post-manifest rollback, failed-frontier preservation, exact binary signed images, a logged stage, two independent internal consumers, a new full-refresh consumer initialized after publication, append-only reversion on a signed delete, a paused consumer across crash/restart, held-reader cleanup blocking, generation-aware reclamation, and five subsequent ordinary differential refresh cycles. A corrupted delete identity is rejected when the exact number of live preimages does not match; the failed transaction restores live rows, frontier, manifest, and identity map, after which the original stage is restored and published successfully. Publication takes sorted topology advisory and stream-row locks, checks the post-lock downstream set against both its pre-lock set and the build's frozen downstream IDs, then locks the build row, CDC buffer, live relation, and stage through commit. It checks the live and stage OIDs after locking, prevents stage DML with `SHARE`, and requires exactly one frontier and build completion row. A separate actual-generator case verifies duplicate identities and representation-sensitive numeric scale. The test asserts the unchanged runtime production cap is 5,000,000 images. The qualification-only 25,000,000 profile remains dormant and its configuration was not changed or activated.

### Matched actual Phase 3.5 comparison on the 20K topology

The bounded comparison uses two initialized 20,000-row stream tables with the 61-column `UNION ALL` projection, 52 text payload columns, both source branches, and all four reporting indexes. It applies the same 100 updates on each source to both topologies (200 changed keys, 400 signed images). For each stream, the real Phase 3.5 stage is built from its full candidate and checked against an exact binary multiset oracle before publication. One path publishes the staged relation by manifest reference; the matched control inserts the same typed images into the ordinary CDC parent, as the existing Phase 4 payload-copy boundary does. Each child is then refreshed through its appropriate reader and checked against the exact live multiset.

After the topology and frozen-downstream checks, the final bounded comparison passed in 139.736 seconds. Its emitted line was:

```text
PHASE35_SIGNED_SEGMENT_20K={"base_rows":20000,"cdc_parent_bytes_after":{"copy_control":4423680,"reference":32768},"cdc_parent_bytes_before":{"copy_control":32768,"reference":32768},"cdc_parent_rows_added":{"copy_control":400,"reference":0},"changed_keys":200,"cluster_lsn_delta_bytes":{"copy_control":21558496,"reference":26877512},"consumer_frontiers":true,"consumer_refresh_us":{"copy_control":221114,"reference":257436},"consumer_window_rows":{"copy_control":400,"reference":400},"copy_stage_dropped_after_append":true,"delta_stage_bytes":{"copy_control":4530176,"reference":4530176},"exact_oracles":true,"generation_identity_map_bytes":114688,"phase35_generation_us":{"copy_control":8143161,"reference":8007665},"phase35_payload_heap_toast_bytes":{"copy_control_before_parent_copy":3891200,"reference_unchanged":3891200},"publication_us":{"copy_control":3109033,"reference":3112363},"scope":"single bounded isolated PostgreSQL container; WAL LSN distance is cluster-wide","segment_retained_total_bytes":4349952,"signed_images":400}
```

`phase35_generation_us` times only the call into the actual Phase 3.5 staging function, excluding candidate/shadow setup and index creation. The reference publication left the physical CDC parent unchanged at 32,768 bytes and inserted no parent rows. The copy control added 400 parent rows and grew the relation to 4,423,680 bytes. The Phase 3.5 payload heap/TOAST footprint was 3,891,200 bytes; the retained phase-3.5 relation totaled 4,349,952 bytes. Its generation-local ID map occupied 114,688 bytes and has no payload columns. Both downstream `DeltaStage` relations had 400 rows and occupied 4,530,176 bytes, showing the current internal refresh still performs that temporary copy for both paths. No extra durable parent payload copy occurs in reference publication; consumer-side temporary materialization remains.

In this final single pair, reference publication took 3.112 s versus 3.109 s for copy. Including Phase 3.5 generation, publication, and one child refresh, the observed totals were 11.377 s reference and 11.473 s copy (about 0.8% lower for reference in this one sample). This is effectively unchanged end-to-end time. The reference consumer refresh was 257 ms versus 221 ms for copy, and both DeltaStage relations occupied 4.53 MB. The reference path left the physical CDC parent unchanged and added no parent rows; the copy control added 400 rows and grew it from 32,768 B to 4,423,680 B. The reference cluster LSN distance was higher (26.88 MB versus 21.56 MB). Those distances are cluster-wide observations from the isolated PostgreSQL container, not worker-attributed WAL. One pair cannot establish a repeatable speedup or WAL reduction. It proves publication-boundary copy elimination and real internal readability by reference, not zero-copy downstream processing or full-scale resource/performance behavior.

The latest source-accurate installed-extension tests ran against `pg_trickle_e2e:phase35-source-bf74c1f-review2`, image ID `sha256:c3b5ac86001a698e1c2dc31ee61749004e66a9ebaf4deca157699e36eb9dabd3` (`linux/amd64`). The small regression passed in 9.991 s and the 20K comparison passed in 139.736 s. The earlier preimage-control attempt failed only because its fixture restore used invalid `INSERT INTO ONLY` syntax; after correcting the test SQL, the final runs passed. The test uses an exact generation/row-offset-to-`change_id` map instead of assuming a contiguous sequence range, and the unique feature image avoids tag races. The publisher checks sorted topology and the build's frozen downstream IDs, locks the catalog/build rows before the CDC buffer and live relation, takes a stage `SHARE` lock before verifying its OID/comment, validates every staged delete preimage by exact count, and checks one-row frontier/build completion updates. Reader SQL binds both segment and parent OIDs; tests reject stale frontiers and wrong stage OIDs. Additional test-only reader hooks cover new/full consumer frontiers and append-only fallback. `just fmt`, `env PATH=/private/tmp/pgtrickle-python:$PATH just lint`, `cargo check --features pg18,e2e-unsafe-test-hooks --lib --test e2e_stable_oid_publication`, `cargo check --features pg18 --lib`, `env PATH=/private/tmp/pgtrickle-python:$PATH python3 -m unittest discover -s scripts -p 'test_*.py'` (410 passed, 1 skipped), and `python3 scripts/ci_pr_suite.py --list` passed. The scoped independent review approved the final locking, topology, preimage, and quoting changes; review was static and did not run tests.

**Current recommendation:** GO for continued isolated, test-only segment research. NO-GO for production or external-consumer integration. The segment view preserves existing internal reader behavior at the CDC boundary, but DeltaStage still copies the entire window; the 20K round timing is effectively unchanged and WAL evidence is inconclusive. Production integration also still requires production-grade manifest ownership/locking and cleanup coordination, including concurrent consumer registration/frontier reset and crash-orphan handling. External output-delta consumers retain their current typed `delta_relation` contract; requirements are listed below and were not changed here.

## Original schema-shaped PoC result (historical; superseded by the source-accurate proof above)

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

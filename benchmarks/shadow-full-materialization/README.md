# Shadow FULL direct-append worker experiment
- Date: 2026-12-16
- Parent: `648e4bc36d61b8766b665d5dc15e54f8afa4d721`
- PG18 E2E image: `pg_trickle_e2e:shadow-materialization-648e4bc-amd64`
- Image ID: `sha256:02658ae47d391009be0830d52e4dea01249353144183bca2858b3869e25c33ed`
- Extension build-input SHA-256: `e187e455246c70ad5ec45e2ed0415ef9ccb77784ec66224e96b194a36ac101f7`
Extension build-input SHA-256: `e187e455246c70ad5ec45e2ed0415ef9ccb77784ec66224e96b194a36ac101f7`

## Current mixed-window follow-up

- Tested source base: `146aea2eb0e17415ba8f6bf85659b007fd15c13f`
- PG18 E2E image: `pg_trickle_e2e:direct-append-mixed-metrics`
- Image ID: `sha256:0fec3740c12f814fad7df85bf7a9794d223a9ffae01601bbd2cbd28bf0641202`
- Extension build-input SHA-256: `fb03f746de8dd23cb28071425115d6670b47d061a08607749f55ddbab511c521`
- Test target: `e2e_shadow_full_tests::test_shadow_full_direct_append_partitioned_sparse_mixed_worker`, two matched repetitions, one worker active at a time.

The image and focused regressions can be reproduced with:

```sh
docker build --platform linux/amd64 --no-cache \
  -t pg_trickle_e2e:direct-append-mixed-metrics \
  -f tests/Dockerfile.e2e \
  --build-arg BUILDER_IMAGE=pg_trickle_builder:pg18 .
PGS_E2E_IMAGE=pg_trickle_e2e:direct-append-mixed-metrics \
  scripts/run_e2e_tests.sh --test e2e_shadow_full_tests \
  test_shadow_full_direct_append_partitioned_sparse_mixed_worker \
  --retries 0 --no-fail-fast --no-capture
PGS_E2E_IMAGE=pg_trickle_e2e:direct-append-mixed-metrics \
  scripts/run_e2e_tests.sh --test e2e_shadow_full_tests \
  test_shadow_full_direct_append_failure_rolls_back_before_frontier_advance \
  --retries 0 --no-fail-fast --no-capture
PGS_E2E_IMAGE=pg_trickle_e2e:direct-append-mixed-metrics \
  scripts/run_e2e_tests.sh --test e2e_shadow_full_tests \
  test_shadow_full_direct_append_rejects_1612_source_and_index_topology \
  --retries 0 --no-fail-fast --no-capture
```

This follow-up adds the default-off `pg_trickle.shadow_direct_append_mixed_experimental` flag. It requires `pg_trickle.shadow_direct_append_experimental=on` and is disabled when the separate sparse-catchup experiment is enabled. Both direct-append GUCs remain off by default.

Eligibility remains limited to a CTE-free, row-preserving tree of keyed scans, pass-through projections, subqueries, and `UNION ALL`. Filters, expressions, joins, aggregates, and other shapes use general DVM. Within the complete writer-fenced staged window, the classifier groups by source OID and exact `__pgt_row_id`; only singleton `I` histories use direct append. Repeated identities and every other action stay in DVM. For a primary-key update, the new-key `I` can append while the old-key `D` stays in DVM. Branch-tagged UNION ALL row IDs preserve source-branch identity. Existing-shadow conflicts are checked before mutation. Both subsets execute in the same transaction, followed by one frontier advancement. Ineligible shapes fall back before mutation.

The worker logs the actual path split after the partitioned route is fully selected. In the 100,000-image one-delete window it recorded 99,999 direct insert events and one DVM event. In the moderate mix it recorded 98,990 direct events and 1,010 DVM events: 98,980 standalone inserts plus ten new-key inserts; 500 signed value-update images, 500 deletes, and ten old-key deletes remain in DVM.

### Matched worker results

Each mode was measured twice with identical inputs and alternating mode order. The two keyed sources each had 41,000 starting rows and approximately 1 KB `text` payloads. Each measured round contained 100,000 CDC images. The fixture ran warm with `work_mem=4MB`; it is a bounded worker experiment, not a full-scale qualification.

| Window | Path | Mean complete round | Mean weighted delta | Mean executor temp writes |
|---|---|---:|---:|---:|
| 99,999 inserts + 1 delete | General | 2,112.5 ms | 100,000 rows / 117,088,256 B | 328,493,652 B |
| 99,999 inserts + 1 delete | Whole-window direct requested (fallback) | 1,858 ms | 100,000 rows / 117,088,256 B | 328,497,748 B |
| 99,999 inserts + 1 delete | Partitioned | 1,746 ms | 1 row / 16,384 B | 4,276,224 B |
| 98,980 inserts + 250 updates + 500 deletes + 10 key updates | General | 2,497 ms | 100,000 rows / 117,088,256 B | 547,381,028 B |
| Same moderate mix | Whole-window direct requested (fallback) | 2,484.5 ms | 100,000 rows / 117,088,256 B | 547,385,124 B |
| Same moderate mix | Partitioned | 1,981.5 ms | 1,010 rows / 1,220,608 B | 17,160,839 B |

Partitioning cut complete-round time by 17.3% for the one-delete case and 20.6% for the moderate mix versus general DVM. Measured executor temp writes fell by 98.7% and 96.9%. CDC staging still wrote about 117.5 MB per round. Partition classification took a mean 511 ms and 594.5 ms, reading 420,503,552 B and 422,051,840 B of temporary relations and writing about 6.0 MB and 6.6 MB. This classification work remains material. Delta materialization fell to 8 ms / 1 row and 20 ms / 1,010 rows. Direct shadow application took 816.5 ms and 935 ms; in the moderate case it was slower than general application, while avoiding most wide-delta work.

Database LSN deltas are database-wide, not worker-isolated. Their two-run means were 231,152,248 / 244,193,292 / 196,916,240 B (general / whole fallback / partitioned) for the one-delete window and 166,256,616 / 188,769,640 / 244,386,132 B for the moderate mix. The moderate-mix partitioned observation is higher; these measurements do not establish a WAL reduction.

Both repetitions passed the exact row-ID and column oracle, and cross-path `EXCEPT ALL` comparisons returned zero differences. The extension was installed from the image above; its build-input hash binds the runtime source used by the experiment. Both experimental GUCs were confirmed off by default.

### Security, #1612 topology, and remaining limits

On the same image, a non-superuser stream owner test injected an error after direct INSERT and before frontier advancement. It passed by verifying exact shadow rollback, unchanged frontier, cleared CDC pin, successful retry, no duplicate row IDs, and equality with the defining query. The #1612 topology test observed 61 source columns, 52 payload columns, two keyed sources with freshness indexes, and five ready shadow indexes: the engine-owned `row_probe_v1(__pgt_row_id)` index plus four cloned reporting indexes. Computed projections and the extra ready indexes make that topology ineligible; the worker correctly used general DVM. This confirms the eligibility check matches the engine-owned shadow schema but does not make #1612 eligible for direct append.

An independent read-only review confirmed the event counts match the source-OID/row-ID predicates, including both halves of primary-key changes. Result oracles and cross-path multiset comparisons cover identities, values, and multiplicities. The review found no correctness blocker for the restricted query shapes.

These are warm-cache bounded fixtures. They do not establish the approximately 11K rows/s full-scale target, exercise cold storage or large TOAST values, or justify another 25M qualification. The partitioned path avoids most wide-delta work, but classification still scans and writes temporary relations. The actual #1612 projection/index topology remains on fallback. Qualification-only and production limits/defaults are unchanged; Phase 3.5 and publication semantics were not modified. #1711 remains draft, and #1561/#1612 remain open and unqualified.

This is a bounded worker experiment, not Shadow FULL qualification. It passed the focused E2E target once (285.4 seconds; 28 sibling tests filtered). The test used one active test container, no more than 200,000 existing rows before a measured round, and at most 100,000 CDC changes per case. It did not change container resource limits, production defaults, or qualification limits.

## Execution path

The worker still pins a complete writer-fenced CDC window and `DeltaStage::prepare` stages each source window in temporary relations. That staging supports the existing complete-window, reconstruction, and bounded-view contract and remains common to both paths. This fixture had no bounded historical-source requirement.

The general path generates DVM SQL over staged CDC, normalizes signed row images, writes the weighted result to `pg_temp.__pgt_delta_*`, and then reuses that relation in shadow DML. The captured general plan contains `Sort`, `Incremental Sort`, `WindowAgg`, aggregates, joins, and repeated CTE scans over the wide output. The explicit weighted relation supports the current multi-statement signed-multiset apply. For the measured keyed insert-only shape, it is avoidable.

The new path is default-off through `pg_trickle.shadow_direct_append_experimental`. It accepts only CTE-free keyed `Scan`/pass-through `Project`/`Subquery`/`UNION ALL` trees, verifies the complete staged window contains only inserts, proves output columns, and checks exact row-ID conflicts before mutation. It emits staged insert images directly into the shadow table and accounts applied rows from that INSERT. The general path handles every ineligible case.

`has_keyless_source=true` on the UNION ALL fixture does not mean its base tables lack keys. UNION ALL has no single child key domain; the established identity is a branch-tagged `SET_KEY`. The direct emitter applies the same branch ordinal and preserves each keyed child's row ID. The engine-owned shadow identity index is an expression index over `row_probe_v1(__pgt_row_id)` for this identity domain. The direct-dispatch performance gate now recognizes that generated index by name and rejects any additional valid ready target index. It does not change the existing sparse-path eligibility contract.

## Repeated matched insert-only rounds

Each case began with 100,000 rows across two keyed source tables and an equal-sized Shadow relation. It staged 100,000 inserts with an average 1,028-byte `text` payload and `delta_work_mem=4 MB`; the target had only the engine-owned row-ID index. Path order alternated. Both cases passed exact row-ID/column oracles and `EXCEPT ALL` returned zero differences.

| Repetition | Direct round | General round | Direct executor temp writes | General executor temp writes |
|---|---:|---:|---:|---:|
| 1 | 1,332 ms | 1,760 ms | 5,218,304 B | 329,364,008 B |
| 2 | 1,336 ms | 1,792 ms | 5,218,304 B | 329,240,208 B |
| Mean | 1,334 ms | 1,776 ms | 5,218,304 B | 329,302,108 B |

Mean complete-round time fell 24.9% (1.33x throughput): about 75.0K versus 56.3K applied rows/s on this bounded fixture. General DVM generation took 13 ms on average, weighted delta materialization 788 ms, and shadow application 593 ms. The direct route generated its SQL in 2 ms on average, spent 234 ms in insert-only/conflict classification, and spent 744 ms applying. CDC staging was effectively equal at 256 ms direct and 258 ms general.

Both paths staged 117,456,896 bytes. The worker's temp-relation counters attributed 117,440,512 B read, 117,030,912 B written, and 117,440,512 B extended during CDC staging. The general path materialized a 117,088,256-byte weighted delta relation; the direct path materialized zero delta rows and zero delta bytes. Database-reported executor temp-file writes fell 98.4% on the direct path.

At `delta_work_mem=64 MB`, a separate pair started from 200,000 existing rows and applied the same 100,000-row window. The direct/general rounds took 1,464/1,809 ms; executor temp writes were 10,436,608/118,240,208 B. The direct EXPLAIN plan had only `Append`, `Subquery Scan`, and `Seq Scan`; the general plan included `Sort`, `Incremental Sort`, and `WindowAgg`. These were planner plans, not `EXPLAIN ANALYZE` runs, and the timing sample was one pair.

## Fallback and indexed-target results

A matched pair with a secondary `payload` index on each target rejected direct dispatch and used general DVM. Before the round the targets had 200,000 rows and about 339.5 MB of secondary-index storage. The two general rounds took 4,840 and 5,322 ms; both exact oracles passed and their complete row multisets matched. This gate avoids selecting direct append in the indexed condition where earlier measurements showed that extra index maintenance could erase its benefit.

Two matched 96,000-action windows mixed inserts, value updates, deletes, and key updates over 100,000 existing rows. Experimental dispatch was enabled for one member of each pair, but both members selected general DVM. The exact row-ID/column oracles passed and both cross-path `EXCEPT ALL` comparisons returned zero differences. The enabled rounds averaged 2,912.5 ms and the disabled rounds 2,949 ms; this small difference is not a claimed improvement. Each general path materialized 96,000 signed images occupying 112,410,624 B.

A separate seeded-conflict case inserted a stale shadow row with the exact incoming row ID. The conflict probe rejected direct append before mutation; general DVM corrected the row, and the exact oracle passed.

At the time of the original `648e4bc` run, the direct branch still lacked a non-superuser rollback test and the #1612 index check had not been validated. The current follow-up above records those installed-extension results. The index-name check is a performance gate and assumes the engine-owned shadow schema; a tampered same-name index could select a slower path, while exact conflict checks still govern correctness.

## I/O limits and interpretation

`pg_stat_database.temp_bytes` reports executor temporary-file writes, not explicit temporary relation extent. The explicit weighted relation's `pg_total_relation_size` is measured separately. In this run the per-backend temp-relation I/O deltas for delta materialization and shadow apply were zero even though the explicit delta relation occupied 117,088,256 B. Therefore this evidence does not claim a reliable physical read-byte count for the delta/apply boundary. PostgreSQL also provides no per-query temporary-file read-byte counter here. Database shared-block reads/hits and WAL LSN distances are database-wide and varied between pairs; they are not treated as worker-isolated reductions.

The payload width was held at 1,028 bytes and runs were warm. The fixture varied existing shadow size (100K and 200K), CDC cardinality (100K insert-only and 96K mixed), secondary-index footprint, and worker delta work memory (4 MB and 64 MB). It did not exercise cold storage or a larger payload/TOAST representation. The measured rates are not evidence of the approximately 11K rows/s full-scale target: the direct route only applies to wholly insert-only, keyed, row-preserving windows with no user index on the target.

The sparse weight-split and raw-delta insert path still starts after general DVM output has been generated; it does not eliminate the dominant materialization work. Keep it default-off and treat it as a separate bounded prototype. At the original `648e4bc` run, mixed-window per-identity classification was unimplemented. The current restricted implementation and its query-shape contract are recorded above; arbitrary query plans still use the general-purpose path.

## Reproduction

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:shadow-materialization-648e4bc-amd64 \
  scripts/run_e2e_tests.sh \
  --test e2e_shadow_full_tests \
  test_shadow_full_direct_append_worker_matched_wide_union_all \
  --retries 0 --no-fail-fast --no-capture
```

The image was built from the `648e4bc` parent plus the candidate source changes using `tests/Dockerfile.e2e`, PG18, and the `e2e-unsafe-test-hooks` feature. No 25M workload or full-scale qualification was run.

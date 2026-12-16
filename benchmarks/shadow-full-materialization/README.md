# Shadow FULL direct-append worker experiment

## Actual #1612 topology follow-up (2026-12-16)

This section supersedes the earlier eligibility conclusion below: the actual 61-column #1612 shape now dispatches through direct append for insert-only windows and through per-identity partitioning for sparse mixed windows.

- Candidate source: `6e335de5b6811e38c0b1d3e0038553fef03fd3b2`.
- PostgreSQL: 18.7. E2E image: `pg_trickle_e2e:1711-topology-candidate`, manifest `sha256:ce44ba7597ab963410514c0fc56a215d61d3f3cbbe909e44421a82092160c80a`.
- Fixture: 200,000 starting rows across two keyed sources (184,000 / 16,000), 61 projected columns including 52 text payloads, actual cast and `rtrim(translate(...))` forms, and the branch-tagged `UNION ALL` query. Each measured window generated 100,000 source change images. The live stream and shadow retained five indexes: the engine row identity `row_probe_v1(__pgt_row_id)` B-tree plus all four nonunique reporting B-trees. `work_mem=4MB`; two matched repetitions; mode order alternated; one worker test ran at a time.
- Modes: `general` disables experimental dispatch; `whole` enables insert-only direct append but leaves mixed dispatch off; `partitioned` explicitly enables both default-off experimental GUCs.

The prior computed-projection rejection was an implementation limitation: the emitter accepted pass-through columns only. It now evaluates only the exact row-local `int4` to `int8` casts and tab/newline/carriage-return `rtrim(translate(text,...))` forms used by this query. The owner-context type lookup must resolve `bigint` and `int8` to `pg_catalog.int8`; the text functions must resolve to immutable, strict `pg_catalog` built-ins. Other expressions still fall back before mutation.

The prior extra-index rejection was a conservative performance gate, not a correctness requirement for these indexes. The worker now permits valid, ready, nonunique, nonpartial, nonexpression B-tree reporting indexes and PostgreSQL maintains them on the direct INSERT. It still requires the engine row-ID index shape and falls back for extra unique, non-B-tree, partial, or expression indexes. The benchmark kept every #1612 reporting index enabled; index maintenance is included in the measured apply time.

### Matched round medians

Times and byte sizes are medians of two repetitions. Delta rows and bytes are measured from the materialization INSERT result and temporary relation size. `DB temp writes` is the `pg_stat_database.temp_bytes` delta for the isolated test database; it counts query temp files, not explicit temporary-relation storage.

| Workload | Mode and path | Round ms | CDC stage ms | Classification ms | DVM delta rows / bytes | Shadow apply ms | DB temp writes MB |
|---|---|---:|---:|---:|---:|---:|---:|
| 100K inserts | General / keyless | 5,702 | 2,640 | 0 | 100,000 / 35.66 MB | 1,014 | 133.3 |
| 100K inserts | Whole / direct append | 5,170 | 2,712 | 286 | 0 / 0 | 2,106 | 53.4 |
| 100K inserts | Partitioned / direct append | 5,224 | 2,692 | 292 | 0 / 0 | 2,186 | 53.4 |
| 99,999 inserts + 1 delete | General / keyless | 5,748 | 2,650 | 0 | 100,000 / 35.66 MB | 1,055 | 133.3 |
| 99,999 inserts + 1 delete | Whole / keyless fallback | 5,784 | 2,705 | 18 | 100,000 / 35.66 MB | 1,000 | 133.3 |
| 99,999 inserts + 1 delete | Partitioned / direct append + DVM | 5,524 | 2,686 | 488 | 1 / 16 KB | 2,246 | 54.1 |
| Sparse mixed: 98,980 appends + 1,010 complex events | General / keyless | 6,271 | 2,680 | 0 | 100,000 / 35.66 MB | 1,020 | 196.3 |
| Sparse mixed | Whole / keyless fallback | 6,250 | 2,692 | 3 | 100,000 / 35.66 MB | 1,002 | 196.3 |
| Sparse mixed | Partitioned / direct append + DVM | 5,678 | 2,689 | 542 | 1,010 / 393 KB | 2,321 | 53.9 |
| Dense mixed | General / keyless | 6,534 | 2,226 | 0 | about 99,000 / 35.30 MB | 1,384 | 249.7 |
| Dense mixed | Whole / keyless fallback | 6,600 | 2,280 | 6 | about 99,000 / 35.30 MB | 1,378 | 249.7 |
| Dense mixed | Partitioned / keyless fallback | 6,712 | 2,314 | 107 | about 99,000 / 35.30 MB | 1,345 | 249.7 |

The actual topology benefits on the windows relevant to #1612. Insert-only rounds improved 9.3% in whole mode and 8.4% in partitioned mode despite direct shadow application taking about twice as long under five indexes. The one-delete partitioned round improved 3.9%; sparse mixed improved 9.5%. Dense mixed stayed on the general path and showed no benefit. The narrow classifier sent 98,990 events directly and 1,010 through DVM in sparse mixed; the one-delete case sent 99,999 and 1, respectively. Frontier advancement completed once per round.

CDC staging remains common to both paths and writes about 34.1 MB of temporary relation pages for the 100K-image insert/sparse windows (stage relation size about 34.6 MB; dense stage about 36.2 MB). Direct classification on partitioned sparse windows still reads 144.7 MB for the one-delete case and 149.9 MB for sparse mixed and writes about 6.8 MB. These `pg_stat_io` temporary-relation counters include page reads and do not imply repeated detoasting of every payload. The classifier groups only by exact source OID, row ID, action count, and insert-only status; it reuses that history table to form the direct and complex subsets. `partition_staged_sources` renames the immutable complete stage and copies only the complex identities. The remaining traffic is measurable, but inspection found no second post-partition conflict probe to remove: the pre-mutation conflict check is performed once and the partition operation preserves those identities under the writer fence.

The earlier 47% WAL increase is not attributable to the catch-up worker. `pg_stat_get_backend_wal(worker_pid)` returned no numeric row for the background worker. The available LSN distance is cluster-wide; in sparse mixed windows it was 109.8 MB general and 138.0 MB partitioned (a 25.7% increase), while other matched cases moved in the opposite direction. These are observations only, not evidence of worker WAL cost or savings.

Every measured path passed the exact row-ID and all-column oracle against the defining query, and every round advanced its frontier. The dense workload's `cdc_input_rows_estimate` reported 98,000 in some rounds although the generator issued 100,000 source images; this is planner/stats telemetry and is no longer asserted as an exact count. Expected fixture cardinality is reported separately. The focused rollback regression also passed with a non-superuser owner: an injected error after direct INSERT preserved the original frontier and left the visible stream at its two baseline rows, released the CDC pin, then retry completed with 102 unique row IDs. If private shadow storage survived failure, the test also verified it held only the two baseline rows.

A scoped independent review found no concrete blocker in computed-projection eligibility, index compatibility, mixed identity partitioning, rollback, or frontier advancement. The reviewer performed static review only; the installed-extension measurements above were run separately.

Reproduction, using the image above, is:

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:1711-topology-candidate \
  scripts/run_e2e_tests.sh --test e2e_shadow_full_tests \
  test_shadow_full_direct_append_matches_1612_source_and_index_topology \
  --retries 0 --no-fail-fast --no-capture
PGS_E2E_IMAGE=pg_trickle_e2e:1711-topology-candidate \
  scripts/run_e2e_tests.sh --test e2e_shadow_full_tests \
  test_shadow_full_direct_append_failure_rolls_back_before_frontier_advance \
  --retries 0 --no-fail-fast --no-capture
```

This bounded 200K-base/100K-window experiment demonstrates applicability to the actual #1612 topology, not the approximately 11K rows/s full-scale target. It does not justify or include another 25M qualification; all production defaults and qualification limits remain unchanged.

- Date: 2026-12-16
- Parent: `648e4bc36d61b8766b665d5dc15e54f8afa4d721`
- PG18 E2E image: `pg_trickle_e2e:shadow-materialization-648e4bc-amd64`
- Image ID: `sha256:02658ae47d391009be0830d52e4dea01249353144183bca2858b3869e25c33ed`
- Extension build-input SHA-256: `e187e455246c70ad5ec45e2ed0415ef9ccb77784ec66224e96b194a36ac101f7`
Extension build-input SHA-256: `e187e455246c70ad5ec45e2ed0415ef9ccb77784ec66224e96b194a36ac101f7`

## Prior mixed-window results at `146aea2`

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

At `146aea2`, eligibility was limited to a CTE-free, row-preserving tree of keyed scans, pass-through projections, subqueries, and `UNION ALL`; computed projections and the actual #1612 reporting indexes still fell back. Within the complete writer-fenced staged window, the classifier groups by source OID and exact `__pgt_row_id`; only singleton `I` histories use direct append. Repeated identities and every other action stay in DVM. For a primary-key update, the new-key `I` can append while the old-key `D` stays in DVM. Branch-tagged UNION ALL row IDs preserve source-branch identity. Existing-shadow conflicts are checked before mutation. Both subsets execute in the same transaction, followed by one frontier advancement. Ineligible shapes fall back before mutation.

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

At `146aea2`, the #1612 topology test observed 61 source columns, 52 payload columns, two keyed sources with freshness indexes, and five ready shadow indexes: the engine-owned `row_probe_v1(__pgt_row_id)` index plus four cloned reporting indexes. That revision correctly fell back because the projection and index checks did not yet support this topology. The `6e335de` result above closes that gap.

An independent read-only review confirmed the event counts match the source-OID/row-ID predicates, including both halves of primary-key changes. Result oracles and cross-path multiset comparisons cover identities, values, and multiplicities. The review found no correctness blocker for the restricted query shapes.

These are warm-cache bounded fixtures. They do not establish the approximately 11K rows/s full-scale target, exercise cold storage or large TOAST values, or justify another 25M qualification. The partitioned path avoids most wide-delta work, but classification still reads and writes temporary relations. At this historical revision the actual #1612 projection/index topology remained on fallback; see the current follow-up at the top. Qualification-only and production limits/defaults are unchanged; Phase 3.5 and publication semantics were not modified.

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

At the original `648e4bc` run, the direct branch lacked a non-superuser rollback test and the #1612 index check had not been validated. The current follow-up above records the later installed-extension results and the verified engine-owned index shape.

## I/O limits and interpretation

`pg_stat_database.temp_bytes` reports executor temporary-file writes, not explicit temporary relation extent. The explicit weighted relation's `pg_total_relation_size` is measured separately. In this run the per-backend temp-relation I/O deltas for delta materialization and shadow apply were zero even though the explicit delta relation occupied 117,088,256 B. Therefore this evidence does not claim a reliable physical read-byte count for the delta/apply boundary. PostgreSQL also provides no per-query temporary-file read-byte counter here. Database shared-block reads/hits and WAL LSN distances are database-wide and varied between pairs; they are not treated as worker-isolated reductions.

The payload width was held at 1,028 bytes and runs were warm. The fixture varied existing shadow size (100K and 200K), CDC cardinality (100K insert-only and 96K mixed), secondary-index footprint, and worker delta work memory (4 MB and 64 MB). It did not exercise cold storage or a larger payload/TOAST representation. At revision `648e4bc`, direct append was insert-only and rejected user indexes; the later `6e335de` path accepts the four nonunique reporting B-trees from #1612. Neither fixture establishes the approximately 11K rows/s full-scale target.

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

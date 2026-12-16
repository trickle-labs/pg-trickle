# Shadow FULL direct-append worker experiment
- Date: 2026-12-16
- Parent: `648e4bc36d61b8766b665d5dc15e54f8afa4d721`
- PG18 E2E image: `pg_trickle_e2e:shadow-materialization-648e4bc-amd64`
- Image ID: `sha256:02658ae47d391009be0830d52e4dea01249353144183bca2858b3869e25c33ed`
- Extension build-input SHA-256: `e187e455246c70ad5ec45e2ed0415ef9ccb77784ec66224e96b194a36ac101f7`
Extension build-input SHA-256: `e187e455246c70ad5ec45e2ed0415ef9ccb77784ec66224e96b194a36ac101f7`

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

An independent read-only review found no correctness or security blocker in the direct path's AST gate, branch identities, complete staged window, conflict check, or transaction ordering. The direct branch still lacks an E2E case using a non-superuser stream owner and an injected failure after INSERT to exercise its owner grants and rollback explicitly. The index-name check is a performance gate and assumes the engine-owned shadow schema; a tampered same-name index could select a slower path, while exact conflict checks still govern correctness.

## I/O limits and interpretation

`pg_stat_database.temp_bytes` reports executor temporary-file writes, not explicit temporary relation extent. The explicit weighted relation's `pg_total_relation_size` is measured separately. In this run the per-backend temp-relation I/O deltas for delta materialization and shadow apply were zero even though the explicit delta relation occupied 117,088,256 B. Therefore this evidence does not claim a reliable physical read-byte count for the delta/apply boundary. PostgreSQL also provides no per-query temporary-file read-byte counter here. Database shared-block reads/hits and WAL LSN distances are database-wide and varied between pairs; they are not treated as worker-isolated reductions.

The payload width was held at 1,028 bytes and runs were warm. The fixture varied existing shadow size (100K and 200K), CDC cardinality (100K insert-only and 96K mixed), secondary-index footprint, and worker delta work memory (4 MB and 64 MB). It did not exercise cold storage or a larger payload/TOAST representation. The measured rates are not evidence of the approximately 11K rows/s full-scale target: the direct route only applies to wholly insert-only, keyed, row-preserving windows with no user index on the target.

The current sparse weight-split and raw-delta insert path still starts after general DVM output has been generated; it does not eliminate the dominant materialization work. Keep it default-off and treat it as a separate bounded prototype. The new direct-append path is the stronger candidate for wholly insert-only windows. Mixed-window per-identity classification remains unimplemented; it needs a correctness proof for each branch's identity histories, key/filter transitions, repeats, and existing-shadow conflicts before dispatch can split a window.

## Reproduction

```sh
PGS_E2E_IMAGE=pg_trickle_e2e:shadow-materialization-648e4bc-amd64 \
  scripts/run_e2e_tests.sh \
  --test e2e_shadow_full_tests \
  test_shadow_full_direct_append_worker_matched_wide_union_all \
  --retries 0 --no-fail-fast --no-capture
```

The image was built from the `648e4bc` parent plus the candidate source changes using `tests/Dockerfile.e2e`, PG18, and the `e2e-unsafe-test-hooks` feature. No 25M workload or full-scale qualification was run.

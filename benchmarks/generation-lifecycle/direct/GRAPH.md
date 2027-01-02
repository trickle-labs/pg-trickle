# Generation-aware upstream reads

The graph overlay keeps the engine OID as the identity for catalog dependencies, retained CDC and stream-table frontiers. Graph definitions use the registered source view explicitly. The view exposes the same row images and native row identity. Its stable selector verifies the pointer, reservation and partition membership under the reading statement's snapshot. A retained transaction resolves the former partition until its snapshot ends. The existing witness controls detach and drop.

The parser maps a source view RTE to the anchor's OID for scan identity, types and DVM dependency keys. It keeps the view's name for execution. Dependency extraction uses the same OID mapping. View inlining stops at this boundary. The bounded-source stage asks for the same stable view from the anchor OID and uses the existing post-frontier signed-image inversion. The parser and DVM operators never resolve a generation number. The child owner needs SELECT on the view, USAGE on its schema and EXECUTE on the fixed selector. It needs no SELECT on the physical anchor, root, slots or leaves. Initialization, reinitialization and native delta staging use that authorization boundary.

## Upstream read audit

| Reader or dependency | Physical-anchor risk | Experimental boundary |
|---|---|---|
| Definition validation and view expansion in api/mod.rs, api/helpers.rs and dvm/parser/rewrites.rs | Inlining a pointer view exposes internal catalogs and registers a partition root or leaf as a base source | Keep the stable view intact. Map its OID back to the anchor before classifying dependencies. Reject an anchor used directly in a graph definition. |
| Scan parser and DVM CDC staging in dvm/parser/sublinks/mod.rs, dvm/diff.rs, dvm/operators/scan.rs and refresh/delta_stage.rs | Delta-only scans need the anchor's buffer and LSN even though their current rows live elsewhere | Preserve the anchor identity and signed buffer throughout. Keep the view's SQL name separately. |
| Endpoint and pre/post-state reconstruction in refresh/delta_stage.rs, dvm/diff.rs and dvm/operators/join_common.rs | Inverting future changes against an empty heap loses unchanged rows and may subtract rows from the wrong baseline | Shared source visibility resolves the stable view. Existing bounded SQL rewriting and signed reconstruction operate on that image. |
| Dimension and row snapshots for joins, including outer, anti, semi, lateral and scalar subquery families | Generated SQL can read a live source outside the delta buffer and subquery paths may use original SQL | The admitted inner-join path uses the same Scan and bounded-source contract. Other join and subquery tree shapes are outside admission. |
| Aggregate rescan, MIN/MAX fallback, DISTINCT, UNION ALL, window, set-operation and recursive operators | Rescan delegates to a live snapshot or builds a private state baseline. Reading an empty anchor can omit unchanged rows or miscount repeated images | Use the shared Scan and bounded-source contract for the admitted aggregate, DISTINCT and UNION ALL trees. Window, recursive, lateral and private set-operation state are outside this fixture. |
| Native initialization and explicit reinitialization in api/helpers.rs and api/alter.rs | The defining query is executed as the owner for initial storage; including the physical anchor produces an empty baseline despite advanced consumer LSNs | Native SQL executes the source view directly. The preexisting upstream catalog lock aligns the initialized rowset with the signed CDC position. |
| Locked FULL and differential reconciliation in api/refresh_ops.rs, refresh/merge and refresh/phd1.rs | Re-execution of a defining query or fallback target can bypass logical storage | The native defining query names the view. Reject implicit FULL for graph children and locked FULL on generation-backed anchors. The manual REINITIALIZE path revalidates the stored differential tree and uses the native protected rebuild. |
| Shadow builder and cutover in refresh/shadow_build.rs, shadow_catchup.rs and shadow_cutover.rs | Old/new capture over the anchor loses deletes and reassignment would break dependency identity | The staged FULL compares the old serving view with the candidate. Finalizer keeps the anchor and atomically advances signed output, frontier and pointer. |
| Immediate transition/enr reads and graph, recursive, coordinated or parallel execution in ivm.rs, refresh/orchestrator.rs and scheduler | These paths have additional live-read, source-lock and atomic-unit assumptions | Graph definitions require DIFFERENTIAL and the fixture pauses scheduler dispatch. Scheduler and these execution modes remain outside this proof. |
| Snapshot export/restore, logical replication/publication, retention, outbox setup and DDL maintenance in api/snapshot.rs, publication.rs, output_delta.rs, alter.rs and refresh retention helpers | Copy, replay, inspection and destructive operations bind to actual storage OIDs. The physical engine is not a full data source | The graph overlay refuses physical snapshot export and restore on generation anchors. The other administrative interfaces retain the physical-table contract and are outside the manual graph fixture. |

Other read sites that only inspect owner, schema layout, keys, relation statistics, generation inventory or buffer receipts continue using the anchor. Template invalidation tracks the same logical source. Stable source view names keep generated read SQL independent of a leaf's OID. The output DVM target still keys its apply template by the selected destination leaf.

## Scheduling work left separate

A scheduler would need storage-mode-aware target and read-provider registration, with validation during graph admission and DDL. Coordinated refresh must choose a matched set of pointers and source frontiers, retain the selected generations through worker execution, and combine those pins with CDC retention. It must handle refresh/reinit versus cutover lock ordering, restart ownership, stale caches, retry windows and budget refusal. Atomic and concurrent execution units need tests against publisher and consumer races, snapshots and cleanup. The manual fixture does not establish those properties.

## Reproduction and evidence

From the repository root, use the Python and local Docker setup in [the direct experiment](README.md). Use the cached amd64 builder image or an equivalent amd64 build of tests/Dockerfile.builder. The separate tag avoids changing the repository's default builder tag.

```sh
docker image tag sha256:bcd955f0be91920f9080d1efc4399dc5376341fd1db0fa175a96544545d5fd92 pg_trickle_builder:pg18-generation-amd64
GENERATION_BUILDER_IMAGE=pg_trickle_builder:pg18-generation-amd64 bash benchmarks/generation-lifecycle/direct/build.sh graph
cd benchmarks/generation-lifecycle
python -m pip install -r requirements.txt
PYTHONPATH=. python -u direct/graph.py small
```

The measured source is b896cdfe609e724535a0a0fd68ca72cc93d43941. PostgreSQL 18.7 ran on linux/amd64 in image sha256:99993b995947dea52e7988e5753383549aa531659343e1cf377201c706c31c15. The installed pg_trickle.so SHA-256 is 8f79956e23cbe241a25c4ef086330f8c06eb7210ace00379a11023516043ca2e. The disposable image leaves shipping configuration intact and runs this database with scheduling disabled. The view mapping uses fixed schema and relation names under trusted, fixed DDL. A production binding would need persistent identity and definition validation.

Two installed campaigns passed. The [final run](../evidence/graph/small.jsonl) also compares all four children after both old leaves are dropped. The [preceding successful run](../evidence/graph/repeat.jsonl) lacks that last comparison. The fixture starts with 20 rows per generation-backed upstream. Four direct FULLs and six real parent differentials exercised inserts, updates, deletes and key changes. Four physical downstream tables ran 12 ordinary differentials and an explicit joined reinitialization. The latter began from deliberately stale data and recorded REINITIALIZE. No refresh history row reported FULL fallback.

Each tested comparison used binary row images and EXCEPT ALL. This includes duplicate outputs from UNION ALL, a changed DISTINCT result, aggregate values, and two-sided join output. A paused UNION ALL consumer recovered from accumulated CDC. An aggregate stopped at the input-boundary barrier while its parent advanced from LSN 0/1FFC3D0 to 0/2089D38. It matched the saved earlier result before catching up. This checks the reconstructed result at the earlier frontier. It does not instrument every native execution branch.

A prepared query on the generation view kept its old value in REPEATABLE READ. A second transaction pinned its snapshot before cutover and read the old data on first relation access afterward. The new generation was visible outside those snapshots. A competing child refresh emitted the native skipped NOTICE while cutover held its lock, with data and frontier unchanged. Both old leaves retired after snapshot protection cleared. The final database was 13,129,407 bytes and the scoped inventory found zero nonzero unmapped files.

| Final run measurement | Observation |
|---|---:|
| Initial FULL of ga / gb, ms | 563.358 / 580.222 |
| Replacement FULL of ga / gb, ms | 904.667 / 689.687 |
| Concurrent mutation callback during replacement of ga / gb, ms | 65.382 / 59.128 |
| Replacement FULL WAL for ga / gb, bytes | 531,256 / 514,760 |
| Median child differential, ms | 42.232 |

Timings are client wall time. The FULL measurements include reservation, worker barriers, index builds and commit observation. They exclude the preceding audit and checkpoints. The delayed-child sample includes its deliberate wait. WAL measures cluster insert-LSN movement.

The harness checked rollback of rows and frontier for injected failure after apply, forced FULL fallback and revocation of SELECT or selector EXECUTE. It also rejected direct anchor dependencies, unsupported graph tree shapes and a physical anchor snapshot export. The restore guard was reviewed statically. The independent review confirmed the source, generated archive, both successful campaigns, exact dependency edges and final recovery inventory.

The [earlier attempts](../evidence/graph/attempts/) retain the anchor-ACL rejection, worker catalog lock conflict, selector EXECUTE gap and harness failures. The native reinitialization call had scheduled a rebuild. The corrected harness verifies the next manual refresh materializes it. Native skips return a NOTICE, so the cutover test checks the notice and unchanged committed state.

**Go for further bounded, manually controlled graph research. No-go for shipping this fixture.** The stable view preserves snapshot selection and logical CDC identity for the admitted plans. General query shapes, DDL evolution, reader privileges under a general registry and scheduler coordination require separate correctness work.

# Direct construction and recovery findings

The test image constructed each published generation directly from the native Shadow snapshot and CDC catch-up. It took no locked FULL path, rewrote no engine heap, and performed no serving copy. The driver verified that the engine OID and filenode remained stable and that the filenode indexed before attachment was the one selected at publication.

## Correctness and fault coverage

- The regular 100-row fixture published twice. An active and a late first-access REPEATABLE READ transaction saw the old generation. A prepared reporting client switched to the new generation. The second publication retained a reader on the first leaf and proved its witness still occupied storage.
- The real source writer committed between the builder's bulk insertion and its commit, while the builder still held the imported snapshot. The final result includes those changes through native catch-up. Each child used its ordinary differential refresh and reached the latest actual signed publication LSN. The paused child consumed both publications when resumed.
- Binary EXCEPT ALL comparisons checked signed D/I payloads including row identities. The duplicate fixture put an identical business row into both UNION ALL branches and changed both occurrences. The serving table and both children retained exactly two copies.
- Forced server exits hit uncommitted bulk work, a concurrent index build, the finalizer after CDC, frontier and pointer changes, and retirement after DROP before commit. Recovery checked the previous pointer, parent and child frontiers, completed refresh IDs and the parent buffer count. The native reaper removed registered abandoned builds. Retirement retried the supported drop. The scoped file audit required zero nonzero unmapped bytes before reservation in the same database.
- The first wide attempt passed publication and downstream checks, then stopped at a retirement assertion because its single VACUUM did not truncate the witness. The reason in that run was not captured. It never detached the leaf. The full failed log is retained. The corrected harness retries the same eligibility check to a deadline before detaching.

## Evidence boundary

Executable 0512265de436a1f961360c956226e7a81ef57c1e uses the overlay built at 3e6acb62300bd5d021d1a5e7feef4fa16bc2ba32. The optional duplicate run used a912ae377b91322bd4ff0c8de489fb26af4dfb34 before the retirement retry. The installed PostgreSQL 18.7 linux/amd64 image is sha256:3c56dae08c9b76b83327a7e2b274aae7f49cc006d2473f2657356d85f6a6a0aa. The installed extension binary SHA-256 is 97d0e7d51d08cc1ebce74fba9d08f60ff57caf7110e176b8b35480e58672f639.

[Small run](small.jsonl) · [Duplicate run](duplicate.jsonl) · [First wide attempt](wide-first.log) · [Final wide run](wide.jsonl)

End-to-end times include reservation, checkpoints, file audit, driver barriers and commit observation. The source writer measurement covers several autocommit mutations after snapshot handoff. The previous adapter measured one insert waiting on the publisher. The direct experiment separately verifies that a concurrent writer can obtain both source ROW EXCLUSIVE locks with NOWAIT during the suspended finalizer. The native recorded fence hold starts after snapshot export and frontier validation and ends at the durable handoff. It excludes initial lock acquisition and export. Pointer time measures the update inside the direct publication transaction. The older adapter's pointer measurement also includes witness and charge bookkeeping. WAL measures cluster insert-LSN movement, and database sizes are point samples. Reader samples are client timings under the named fixture.

The single publisher owns the disposable database and assumes fixed DDL. The test finalizer branches before stock physical replacement checks that are specific to rename. It keeps the signed-diff topology and frontier checks. The stable engine anchor remains allocated and ordinary parent differential refresh still targets it. The budget and inventory apply to this fixture, with two generation leaves plus the permanent anchor. The probe exercises named crash points. Allocation itself, a crash during diff staging or detach, competing publishers and arbitrary PostgreSQL tablespaces require separate validation.

## Measured wide publications

| Measurement | Direct first | Direct second | Locked adapter from 3f0705f3 |
|---|---:|---:|---:|
| End to end, s | 26.553 | 25.685 | 29.369 |
| Native snapshot handoff hold, ms | 7 | 7 | — |
| Concurrent writer batch, ms | 76.782 | 64.457 | — |
| Source writer lock probe during publication, ms | 2.551 | 2.467 | — |
| Insert waiting on source fence, s | — | — | 29.281 |
| Reporting index creation, ms | 237.302 | 215.034 | Empty indexes, then indexed copy |
| Additional full indexed copy, s | 0 | 0 | 5.623 |
| Signed diff staging, s | 8.107 | 8.452 | Included in locked FULL |
| Pointer update, ms | 1.128 | 1.037 | 2.236 |
| WAL, bytes | 280,522,256 | 320,665,712 | 617,357,760 |
| Published leaf, bytes | 217,374,720 | 217,366,528 | 217,587,712 |
| Database after publication, bytes | 684,652,223 | 903,149,247 | 900,743,695 |

On the first direct publication the prepared reporting client completed 3,425 queries with p99 10.729 ms and maximum 37.314 ms. This client ran through admission, build, indexing, catch-up and cutover. The earlier adapter's sampling interval covered the locked refresh and used both scans and point reads. The durations and WAL estimates characterize these runs with their own boundaries.

The wide database was 466,114,239 bytes immediately before first successful admission. The second publication retained the first leaf until the witness cleared. It therefore peaked at two indexed generations plus the original engine anchor, even though the second generation had only one construction.

Independent review verified the isolated guards, snapshot-free indexing wait, the small fault evidence, and the fail-closed witness retry. Local `just fmt`, `just lint`, Python Ruff checks, and shell syntax validation passed. The repository script suite ran 410 tests with one skip and no failures.

After the retirement crash and retry the wide database measured 686,741,183 bytes. The inventory found zero nonzero unmapped bytes, and the database admitted another reservation. During the retry, pg_stat_activity and pg_stat_progress_analyze showed autovacuum computing statistics on the former leaf with an older backend snapshot. The witness remained allocated until PostgreSQL could reclaim it. Autovacuum ran to completion.

**Go for bounded research.** The test replaced the inherited refresh-long writer fence with the native snapshot handoff, and removed the second full indexed copy. Build, index maintenance, signed diff staging, snapshot retention and WAL still have measurable costs. **No-go for shipping this fixture.** The engine anchor still owns the native stream-table identity, parent differential dispatch cannot yet target the selected leaf, and the tested cleanup protocol has a single publisher and fixed DDL.

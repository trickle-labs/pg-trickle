# Writer fence and crash recovery follow-up

The installed prototype at 3f0705f3 remains a no-go. Its 29.28 s source writer wait comes from a transaction boundary shared by the private locked rebuild and the additional indexed serving copy. Crash recovery can restore the old generation and still leave the private rebuild's new physical files on disk.

## Writer lock lifetime

1. The adapter opens a transaction and calls the actual manual refresh API on AUTO engine. The manual path computes a safe upper bound. The forced FULL result returns through the locked fallback in [refresh_ops.rs](../../src/api/refresh_ops.rs#L1326).
2. [execute_full_refresh_target](../../src/refresh/merge/mod.rs#L112) calls [lock_source_relations](../../src/cdc/mod.rs#L521). That function takes source and descendant SHARE locks in OID order. The concurrent INSERT needs a conflicting ROW EXCLUSIVE lock. The prototype deliberately starts it after it sees SHARE granted and verifies pg_blocking_pids before commit.
3. The fallback captures the old downstream image, truncates engine, loads the replacement into its heap and indexes, and emits signed I/D images. The manual success finalizer records the frontier and history. Returning from the SQL function leaves the transaction open and the locks held.
4. The caller copies engine into the five-index leaf, attaches it, and updates the pointer and witness. Only the outer commit releases the locks. The signed buffer and both data surfaces become durable at that commit.

The earlier wide run measured 23.669 s for the locked FULL and its signed CDC, 5.623 s for the extra indexed copy, 2.236 ms for pointer bookkeeping and 47.682 ms for commit. Complete refresh took 29.369 s. The concurrent source insert took 29.281 s. A new leaf used 217,587,712 bytes. Refresh-window WAL was 617,357,760 bytes and the slowest of 10,299 overlapping reads was 29.009 ms. These are the [3f0705f3 baseline](RESULTS.md). No direct-build refresh timing can be inferred from the pointer-only control below.

## Direct generation design

The installed extension has no supported path for this experiment. [#1721](https://github.com/trickle-labs/pg-trickle/pull/1721) guards Shadow admission, the snapshot helper and builder, cutover, and refresh dispatch independently. Its eligibility checks also exclude partitioned stream tables. The stock [cutover](../../src/refresh/shadow_cutover.rs#L471) combines signed diff publication with ACCESS EXCLUSIVE locks, physical rename, catalog identity changes and retirement. Calling it first would already have performed the physical replacement. The existing locked FULL and later differential paths address the physical stream table by its identity and name. Pointing only the FULL insert at a leaf would leave CDC and later differential refresh targeting different data.

A separate test build would need a generation-aware owner and finalizer. The bounded design is to opt in one keyed UNION ALL with logged trigger buffers and hold the same publisher exclusion across the attempt:

- Reserve bytes and slots and register the leaf and its storage before bulk writes. For this topology, precreate and commit empty indexes so the build does not allocate replacement filenodes in the build or publication transaction. Keep a committed build state and reconcile OIDs and file accounting before retrying. Measure and include index maintenance during insertion.
- Reuse the [snapshot handoff](../../src/refresh/shadow_build.rs#L435) contract. Pin retention before releasing the full source fence. The builder imports the exported snapshot, takes ACCESS SHARE on the frozen sources and waits for the WAL-logged baseline pin. Populate the leaf directly through the native FULL query and row identity code. Use the existing [baseline-seeded catch-up](../../src/refresh/shadow_catchup.rs#L113) and its source-window validation. Defer if any window is incomplete, topology changes or catch-up cannot bound the remaining work.
- Keep the old published generation stable while staging the existing signed old/new comparison. At publication, recheck both frontiers, ownership, source topology, capture identity and staged diff validity. Account for any changes since diff staging with the exact signed comparison at the final frontier, or retry when that cannot fit inside the final fence. Coupling slot attachment, the logical pointer, signed D/I with its real publication LSN, success history, and new frontier in one logged transaction is mandatory. Release retention only after the handoff is durable and keep downstream retention governed by real consumer frontiers.
- Bind ordinary differential execution to the active leaf under the same publisher exclusion. Retain old leaves until snapshots permit retirement. A failure must leave the prior pointer, output frontier and CDC visible, with the unpublished leaf still registered for supported disposal.

The direct path needs those changes together. This follow-up did not bypass the release containment or ship a second, simplified fence implementation. It uses an isolated storage control to test one prerequisite for the design.

## Physical attribution

Run on the same PostgreSQL 18.7 installed image as the [baseline](README.md), from this directory with the same virtual environment and Docker settings.

```sh
python -u recovery_probe.py small
python -u recovery_probe.py wide
```

The control commits the filled and indexed leaf before publication. It crashes the server twice after attach and pointer update before commit. After each crash it checks the original pointer, frontier, latest completed refresh ID and parent output buffer count, engine/output equality, leaf OID ownership, and prior witness. It inventories the relation files, drops the owned detached leaf and witness, checkpoints, and reconciles again before reserving another generation. This is a storage control. It does not advance the extension's frontier or exercise a new refresh path.

The installed path invokes the original FULL and copy together and crashes at the same point. The publisher records new relative file paths and their OID and relation names from inside the uncommitted transaction. After restart the pre-publication catalog file mapping is restored. The physical audit includes numeric main files, forks and segments in the fixture database's default tablespace. It logs mapped bytes, nonzero unmapped bytes and zero-length unmapped file counts separately, alongside database bytes and WAL directory bytes. Other databases, tablespaces and temporary spill files are outside the scoped inventory. These figures measure file lengths rather than free filesystem blocks.

PostgreSQL 18.7 allocates replacement heap and TOAST storage and rebuilds the indexes during [transactional TRUNCATE](https://github.com/postgres/postgres/blob/REL_18_7/src/backend/commands/tablecmds.c#L2117-L2144). The backend [records new relation storage for deletion on transaction abort](https://github.com/postgres/postgres/blob/REL_18_7/src/backend/catalog/storage.c#L148-L158). A server crash can interrupt the transaction before it logs the abort and leave replacement files behind. In the small installed probe, 81,920 nonzero bytes matched the transaction's replacement engine heap, FSM and indexes. OIDs still pointed to the old storage. The bytes survived repeated CHECKPOINT, the supported DROP of the registered leaf and witness, and VACUUM of engine. Only the mapped leaf files were reclaimed. An unmapped zero-length file is recorded separately and does not explain the byte discrepancy.

The broad fork and segment inventory is diagnostic. The existing adapter independently refuses admission when it sees an unmapped numeric main file, as in these findings. When any nonzero residue is detected, the probe stops admitting builds and discards the disposable container through Testcontainers. There is no in-place cleanup demonstrated for those unmapped files. A supported database teardown or verified logical rebuild on fresh storage would be a separate recovery operation. No raw relation files are deleted by this diagnostic.

| Diagnostic outcome | Small | Wide |
|---|---:|---:|
| Pointer-only crashes with same-database readmission | 2 | 2 |
| Pointer-only nonzero unmapped bytes | 0 | 0 |
| Installed FULL crash nonzero unmapped main files, bytes | 57,344 | 215,531,520 |
| Additional unmapped FSM bytes | 24,576 | 90,112 |
| Nonzero unmapped bytes after DROP, CHECKPOINT and VACUUM | 81,920 | 215,621,632 |

Wide mapped storage fell by 217,595,904 bytes when the registered failed leaf and witness were dropped. The unaccounted bytes stayed flat and matched only the replacement engine heap, TOAST, indexes and their FSM forks. The wide main-file subtotal exactly reproduces the earlier figure. This distinguishes owned storage that PostgreSQL can reclaim from nonzero files whose catalog mappings were rolled back.

Executable revision b174ad4748736f10c6e675946608b33d5fe7d091. [Small evidence](evidence/recovery/small.jsonl) · [Wide evidence](evidence/recovery/wide.jsonl). The [installed artifact provenance](README.md#evidence-and-scope) is unchanged. `just fmt`, `just lint`, `ruff format --check *.py` and `ruff check *.py` passed. Repository script tests ran 410 with one skip and no failures. Independent static review traced Shadow containment and cutover coupling and checked the diagnostic against the results.

**Decision.** No-go for the installed adapter. A committed, inventoried leaf makes pointer-only recovery repeatable on this fixture. The actual FULL transaction still changes filenodes and produces persistent unaccounted storage on crash. Neither the writer wait nor redundant indexed copy was eliminated. A new direct-build design would first need a permitted isolated implementation and proof of a complete CDC window, a bounded writer fence and recovery during allocation and bulk fill as well as publication.

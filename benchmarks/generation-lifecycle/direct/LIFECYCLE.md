# Generation-backed FULL and DIFFERENTIAL lifecycle

The lifecycle image applies the direct overlay and a differential targeting overlay to a disposable source archive. [The original direct experiment](RESULTS.md) and [the installed adapter](../RECOVERY.md) remain separately reproducible.

From the repository root, build under the Docker and Python prerequisites in the [direct experiment](README.md). Run the twenty-thousand-row fixture after the small fixture completes.

```sh
bash benchmarks/generation-lifecycle/direct/build.sh lifecycle
cd benchmarks/generation-lifecycle
python -m pip install -r requirements.txt
PYTHONPATH=. python -u direct/lifecycle.py small
PYTHONPATH=. python -u direct/lifecycle.py wide
```

## Relation identity and refresh boundaries

The engine and both downstream stream tables initialize against empty keyed sources. The runner then loads the sources through actual trigger capture before the first direct FULL. The engine remains a physically empty ordinary stream table, with its native row-identity index and catalog identity. pg-trickle uses its OID and logical pgt_id for source dependency edges, stable output buffer schema, row-identity validation, ownership and refresh history. The runner checks its row count, OID, filenode, total size and index count throughout. The reporting indexes belong to each serving leaf. General downstream plans may read the physical upstream to reconstruct an endpoint. This proof covers two ordinary projection consumers of the engine's signed buffer. It does not establish that the anchor or its native index can be dropped, or that joins, consumer FULL rebuilds or arbitrary clients can use the empty physical relation.

The normal manual differential API takes the stream-table advisory and catalog locks. A Shadow cutover takes those same locks before advancing the pointer. The differential executor resolves the selected generation by pointer, registered OID, completed build inventory and attached partition membership. It binds native apply SQL and the pre/post image reads to that leaf. SQL template identity includes its OID, so a cache entry from the former generation cannot direct changes there. Delta planning still sees the original defining query, logical metadata and source OIDs. The existing native CDC buffer, frontier finalizer and history remain keyed to the engine. Locked FULL is rejected for these fixture relations in the isolated image, including when differential execution requests a fallback. The shipping source tree and dispatch stay untouched by the overlay.

Five ordinary manual differential refreshes run after each direct FULL. Each cycle commits an insert, update and delete in source transactions, checks source-buffer heads against the resulting frontier, and requires new DIFFERENTIAL history without fallback for the parent and refreshed children. It checks binary multisets for complete parent and child output. The signed oracle compares affected rows by identity and binary row images, using the entire newly published batch. The small fixture produces duplicate business rows with distinct branch identities and updates both occurrences. The paused second child remains unchanged across the second FULL and catches up from the accumulated buffer on the next differential cycle.

The driver holds a read snapshot across a differential update and active and late read snapshots across the second successful FULL. A generic prepared query crosses the pointer switch. A staged source writer commits during the second direct build, and the driver probes both source writer locks during the suspended finalizer. Cancellation and forced server crashes interrupt differential refresh after apply, CDC publication and frontier/history updates before commit. A separate direct FULL crash covers the same boundary for a pointer switch from an already active generation. Recovery reuses the same database, verifies the prior state, and replays pending inputs. Retirement waits for PostgreSQL to reclaim its witness, forces a crash during the detached DROP, checks rollback and retries supported cleanup. The physical audit covers fixture database relation files, their forks and segments. WAL and other files are separate samples.

## Run provenance

The measured executable is 4959f7a61e4ca5e82b77dba0b5bb953c426538a5. The PostgreSQL 18.7 linux/amd64 test image is sha256:6744d951c29136af3d5e7af9944b6eee8352ec2770fc799fd5f64f18bb35bcc6 and its installed pg_trickle.so SHA-256 is 77a9d30eac393b139fdd6be68bacc8adad1bf86a7fac2ff04a3861a969e88b1d.

The [small run](../evidence/lifecycle/small.jsonl) passed before wide started. The [first discovery attempt](../evidence/lifecycle/discovery-failed.log) rejected both fallback and invalid target selection. The invalid target returns a generic pgrx SPI empty-result error. The original harness expected the custom diagnostic and stopped. The final harness asserts the observed error and verifies prior-state rollback.

The earlier adapter began with both the engine and children already materialized. This experiment bootstraps from empty. The first FULL emits signed inserts for every output row, so its WAL and retained CDC storage differ from the steady-state replacement. The first FULL timing starts after source load. There is no writer batch during that initial build. The second FULL reports a real mutation batch before catch-up and a NOWAIT source writer-lock probe during publication. End-to-end FULL times include admission and driver barriers. Parent differential durations and WAL intervals include the normal transaction through commit and exclude multiset oracles. Child WAL includes the subsequent oracle interval. Prepared timings include the work windows exercised by each client. File lengths and database bytes are sampled separately from WAL.

Independent review inspected the generated archive and logs. The fixed fixture uses only keyed UNION ALL and two projection consumers, with manual scheduling and fixed DDL. General source reads, competing publishers, automatic scheduling and arbitrary differential shapes need a separate contract.

## Measurements and outcome

The [wide run](../evidence/lifecycle/wide.jsonl) passed after small. Both had two committed FULL publications, ten committed DIFFERENTIAL cycles, and four injected failures followed by successful retry or readmission. Source frontiers matched both real source-buffer heads in every measured differential cycle. One child held its frontier and data through cycle five and the second FULL, then converged on cycle six. The source and serving rows and the two refreshed child multisets matched at each checked boundary.

| Measurement | Small with duplicates | Wide, 20K rows and five indexes |
|---|---:|---:|
| Initial direct FULL, ms | 738.239 | 31,071.527 |
| Second direct FULL, ms | 859.070 | 26,566.054 |
| Initial FULL WAL, bytes | 1,085,384 | 864,523,680 |
| Second FULL WAL, bytes | 706,176 | 280,401,664 |
| Second FULL concurrent mutation batch, ms | 57.854 | 79.032 |
| Source writer lock probe during second publication, ms | 2.588 | 2.475 |
| Second FULL pointer update, ms | 1.149 | 1.131 |
| Parent differential min / median / max, ms | 43.386 / 55.162 / 293.953 | 91.742 / 116.578 / 3,088.812 |
| Parent differential WAL min / median / max, bytes | 174,336 / 199,100 / 424,960 | 641,608 / 711,684 / 198,832,704 |
| First differential prepared queries / p99 / max, ms | 64 / 15.417 / 15.417 | 4,630 / 4.186 / 17.047 |
| Second FULL prepared queries / p99 / max, ms | 257 / 2.491 / 15.073 | 7,283 / 3.640 / 23.730 |
| Database with both leaves after second FULL, bytes | 13,244,095 | 1,131,607,743 |
| Database after retirement recovery, bytes | 13,473,471 | 908,523,199 |
| Witness wait and detach after cycle ten, ms | 14.152 | 14.105 |
| Empty engine anchor throughout, bytes | 16,384 | 16,384 |

The first wide differential was the latency and WAL outlier. It followed the initial 20K-image publication. The subsequent nine parent differential refreshes took 91.742–430.187 ms. Wide child A's median refresh was 56.205 ms and B's was 52.824 ms, with B catching up on cycle six in 56.319 ms. The stored logs include every cycle. Reported database totals include the active leaf, retained signed buffers, sources, and children. Temporary and mapped storage may change across restart. Both final inventories contained zero nonzero unmapped relation bytes and the same databases accepted another reservation.

Local formatting, lint, Ruff and shell syntax checks passed. The script suite ran 410 tests with one skip and no failures.

**Go for the bounded manual lifecycle.** Direct FULL and ordinary differential refresh can share generation-backed data and the real CDC identity in this fixture. **No-go for shipping the prototype.** The empty physical anchor still carries dependencies and row schema that existing consumers and recovery paths can require. Consumer plans that read the physical upstream need a generation-aware read contract. The fixed-DDL, manual scheduler and scoped recovery assumptions also remain.

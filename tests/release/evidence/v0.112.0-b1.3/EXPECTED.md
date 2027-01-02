# B1.3 Frozen Witness Ledger — Retention-Specific Lifecycle and SQL Composition

## Scope and contract

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **draft**)
- **Target milestone**: `v0.112.0` (B1.3 only; **not** public TRIM activation, **not** completion of Stage B1)
- **Public hypertable retention**: **Disabled** (TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal all remain disabled)
- **Source-driven contract**: External source removal occurs independently. `pg_trickle` reconciles the resulting live source through protected `FULL` reconstruction and may certify TRIM semantics **only** when protected evidence proves the required typed cutoff, complete-group equivalence, and valid per-consumer identities.
- **#2071 coordination**: At freeze time, PR #2071 (`fix/transient-hypertable-chunk-ghost-row`, head `e28672cb49aaab698c643df97083d1205a09c98f`) is **open and unmerged**. B1.3 development runs against the existing Stage B1 branch (`has_pending_removed_hypertable_capture()` from `58e9365a`) without redesigning the shared helper. Final integrated Stage B1 qualification requires reconciling merged #2071 and requalifying B1.0a, B1.1a (including W7), B1.2 (210/210), and B1.3 on the finalized runtime.

## Composition evaluation questions (L1)

For every witness, three independent questions are recorded and asserted separately:

| Question | Required evidence |
|---|---|
| Live-source correctness | Independent Oracle A: defining SQL executed directly against the current live source |
| Retention cutoff equivalence | Independent Oracle B: defining SQL with typed `time_key >= cutoff` applied to pre-removal source contributions before grouping/aggregation |
| Retention certification authorization | Protected proof status, valid identities (`source_oid`, `hypertable_id`, `dimension_id`, `attnum`, `type_oid`, `query_hash`), typed ranges, cutoff, consumer baseline promotion |

### Operation dispositions

1. **Ordinary differential maintenance** (`differential`)
2. **Protected FULL/REINITIALIZE recovery** (`reinitialize`)
3. **Ordinary recovery without retention certification** (`ordinary-recovery-uncertified`)
4. **Qualified retention certification** (`qualified`)
5. **Fail-closed rejection** (`rejected`)
6. **Unsupported upstream operation** (`unsupported-upstream`)

## Fixed lifecycle inventory (L2 — L01–L20)

| ID | Lifecycle scenario | Required retention-specific observation | Disposition | Coverage |
|---|---|---|---|---|
| L01 | Ordinary rollover | Exact differential maintenance; no false retention certification | `differential` | B1.3 (`L01-rollover`) |
| L02 | Late historical data (before & after cutoff) | Exact live-source result; cutoff equivalence evaluated separately | `differential` / `ordinary-recovery-uncertified` | B1.3 (`L02-late-data`) |
| L03 | Late historical chunk creation | Exact results; protected recovery; proof reevaluated | `reinitialize` / `ordinary-recovery-uncertified` | B1.3 (`L03-late-chunk`) |
| L04 | Transient historical creation/removal | No ghost contribution; consumer-independent recovery | `reinitialize` (via `has_pending_removed_hypertable_capture()`) | B1.3 (`L04-transient-chunk`) + B1.1a `W7` |
| L05 | Aligned complete-group removal | Exact Oracle A & B; certification **only** when qualified | `qualified` | B1.3 (`L05-L08-aligned-union`) |
| L06 | Non-aligned or partial-group removal | Ordinary recovery without unproved certification; baseline unchanged | `ordinary-recovery-uncertified` | B1.3 (`L06-non-aligned`) |
| L07 | Surviving expired range | `ExpiredRangeRemains`; baseline unchanged; nullable aggregate exact | `ordinary-recovery-uncertified` | B1.3 (`L07-expired-remains`) + B1.0a `C01` |
| L08 | Multiple complete expired chunks | Exact union/group semantics across adjacent removed chunks | `qualified` | B1.3 (`L05-L08-aligned-union`) |
| L09 | Populated attachment (`CALL attach_chunk`) | Protected recovery; identity revalidated; prior baseline not falsely promoted | `reinitialize` | B1.3 (`L09-L10-attach-reattach`) |
| L10 | Reattachment | No inferred historical continuity; certification rejected on new/reattached member | `reinitialize` / `ordinary-recovery-uncertified` | B1.3 (`L09-L10-attach-reattach`) |
| L11 | Supported chunk split (`CALL split_chunk`) | Protected lifecycle reconciliation; `replace_chunk` unavailable upstream (PR 3A) | `reinitialize` (`replace_chunk`: `unsupported-upstream`) | B1.3 (`L11-split`) + B1.1a `W5` |
| L12 | Physical-only storage transition | Existing continuity rules preserved; physical filenodes excluded from logical identity | `reinitialize` | B1.3 (`L12-L13-compression`) |
| L13 | Compression/decompression with uncertain continuity | Conservative recovery; backing relation never becomes independent logical source; differential resumes | `reinitialize` then `differential` | B1.3 (`L12-L13-compression`) |
| L14 | Autonomous retention policy | Actual scheduled TimescaleDB background worker execution; exact result; no ghost rows | `reinitialize` | B1.3 (`L14-autonomous-policy`) + B1.1a `W7` |
| L15 | Autonomous columnstore policy | Composes with protected recovery without losing rows or promoting uncertified baseline | `reinitialize` | PR 3A/3C preserved; note: columnstore policy timing covered separately |
| L16 | Capture rebuild with pending CDC | Consumer obligations preserved across recovery | `reinitialize` | B1.2 (`T1`–`T5`) |
| L17 | Multiple consumers at different frontiers | Independent retention baselines; qualified consumer promotes own baseline while unqualified peer does not | `qualified` (A) / `ordinary-recovery-uncertified` (B) | B1.3 (`L17-L18-multi-downstream`) |
| L18 | Downstream stream table | Exact propagation from committed parent reconstruction; no uncommitted visibility | `differential` / `reinitialize` | B1.3 (`L17-L18-multi-downstream`) |
| L19 | Transaction/savepoint rollback | No unauthorized durable baseline promotion | `rejected` / rollback | B1.3 (`L19-savepoint-rollback`) + B1.2 (`T4`) |
| L20 | Subsequent healthy refresh | Correct ordinary differential maintenance resumes after every recovery | `differential` | B1.3 (`L20-post-recovery-diff` and per-case checks) |

## SQL composition inventory (L3)

Based on the actual Stage B1 proof code (`src/dvm/retention/hypertable/backend.rs::key()` and `src/dvm/retention.rs::validate_builtin_aggregates()`):

- **General SQL compatibility** (PR 3C / PR 4) is strictly broader than **retention-certification eligibility**.
- `backend.rs::key()` admits only: `CMD_SELECT`, `hasAggs = true`, `hasGroupRTE = true`, `groupingSets = NULL`, `setOperations = NULL`, `havingQual = NULL`, `hasWindowFuncs = false`, `hasSubLinks = false`, `hasTargetSRFs = false`, `cteList = NULL`, `limitCount = NULL`, `limitOffset = NULL`, `distinctClause = NULL`, `rtable.len() == 2` (single direct inherited hypertable source), `list_length(groupClause) == 1`, and raw time dimension or trusted 2-arg `time_bucket('1 day' | '1 hour', dim)`.
- `validate_builtin_aggregates()` admits only aggregates defined in `pg_catalog` with `prokind = 'a'`.

| SQL family | General SQL support | Retention-proof admission | Witness |
|---|---|---|---|
| Raw time-dimension grouping | Supported | **Eligible** | B1.0a (`T01`–`T03`) + B1.3 |
| Two-argument `time_bucket('1 day'|'1 hour', dim)` | Supported | **Eligible** | B1.3 (`L01`, `L05-L08`, `L17`) |
| `COUNT(*)`, `COUNT(col)`, `SUM`, `AVG`, `MIN`, `MAX` | Supported | **Eligible** | B1.3 (`L05-L08-aligned-union`) |
| Nullable aggregate inputs | Supported | **Eligible** | B1.3 (`L05-L08`, `L07-expired-remains`) |
| `HAVING` (e.g. `MIN`/`MAX` with `HAVING`) | Supported (PR 3C) | **Rejected** (`havingQual` non-null) | B1.3 (`SQL-having-rejected`) |
| Bookends `first()`, `last()` | Supported (PR 4) | **Rejected** (not `pg_catalog` built-in aggregate) | B1.3 (`SQL-bookends-rejected`) |
| Filtered `histogram()` | Supported (PR 4) | **Rejected** (not `pg_catalog` built-in aggregate) | B1.3 (`SQL-histogram-rejected`) |
| `time_bucket_gapfill()` / `locf()` / `interpolate()` | FULL-only (DIFFERENTIAL rejected) | **Rejected** | B1.3 (`SQL-gapfill-rejected`) |
| Mixed join with native dimension table | Supported | **Rejected** (`rtable.len() != 2`) | B1.3 (`SQL-join-rejected`) |
| Downstream grouped stream table | Supported | Propagates committed parent output | B1.3 (`L17-L18-multi-downstream`) |

## Bounded lifecycle-by-SQL matrix (L4)

This matrix is intentionally bounded (not exhaustive cross-product) to exercise meaningful semantic interactions:

| Pair | Lifecycle | SQL / graph witness | Why it adds meaningful coverage |
|---|---|---|---|
| M01 | Ordinary rollover | 2-arg `time_bucket` grouped rollup | Verifies differential continuity and no false certification |
| M02 | Late historical write (before & after cutoff) | `COUNT`/`SUM`/`AVG` | Separates Oracle A (live source) from Oracle B (cutoff) |
| M03 | Aligned complete-group removal (multiple chunks) | `COUNT(*)`/`COUNT(v)`/`SUM`/`AVG`/`MIN`/`MAX` + NULLs | Verifies exact reconstruction and qualified baseline promotion |
| M04 | Non-aligned cutoff removal | Grouped rollup | Verifies ordinary recovery without baseline promotion |
| M05 | Surviving expired range | Nullable aggregate | Verifies `ExpiredRangeRemains` + exact NULL semantics |
| M06 | Attachment & reattachment | Grouped rollup | Verifies identity revalidation and no inferred continuity |
| M07 | Chunk split (`split_chunk`) | Grouped rollup | Verifies protected recovery on supported replacement |
| M08 | Compression / decompression | Grouped rollup | Verifies conservative recovery and differential resumption |
| M09 | Autonomous retention policy | Grouped rollup | Verifies actual background worker execution and zero ghost rows |
| M10 | Transient historical removal | Multi-consumer + rollup | Verifies `has_pending_removed_hypertable_capture()` with independent consumers |
| M11 | Complete-group removal | `MIN`/`MAX` with `HAVING` | Verifies exact ordinary PR 3C visibility while retention proof rejects `HAVING` |
| M12 | Removal & late INSERT | `first()`/`last()`/filtered `histogram()` | Verifies ordinary exact recomputation while retention proof rejects non-builtin aggregates |
| M13 | Removal & dimension update | Mixed join with native dimension table | Verifies exact joined output while retention proof rejects `rtable.len() != 2` |
| M14 | Protected recovery | Downstream stream table | Verifies durable propagation without leaking uncommitted peer state |
| M15 | Unsupported retention SQL | `time_bucket_gapfill()` | Verifies FULL-only behavior, DIFFERENTIAL rejection, and retention-proof rejection |

## Required configuration matrix (L10)

All B1.3 installed-extension witnesses run on:
- PostgreSQL 18.7 / TimescaleDB 2.31.2 (`linux/amd64`, `linux/arm64`)
- PostgreSQL 18.7 / TimescaleDB 2.32.1 (`linux/amd64`, `linux/arm64`)
- PostgreSQL 18.7 / TimescaleDB 2.32.3 (`linux/amd64`, `linux/arm64`)

With native PostgreSQL controls and PR 3C regressions preserved.

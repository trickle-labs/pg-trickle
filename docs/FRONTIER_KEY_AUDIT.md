# Frontier key contract and audit

`pgt_stream_tables.frontier` keeps the existing JSONB shape. Its
`sources` object uses two separate key namespaces:

| Source kind | Persisted key | Example |
| --- | --- | --- |
| Base relation | Decimal relation OID | `"16384"` |
| Stream table | `pgt_` followed by `pgt_id` | `"pgt_65"` |

Rust uses `FrontierSourceKey::BaseRelation(oid)` and
`FrontierSourceKey::StreamTable(pgt_id)` to encode, parse, set, and access
these entries. The numeric values may be equal; the encoded keys remain
distinct. The JSONB map is private to `Frontier`, so callers use typed keys or
the explicitly base-only/stream-only accessors.

SQL must follow the same source-kind contract. Bind a key produced by
`FrontierSourceKey::encoded()` when looking up a mixed-source frontier. A
`source_relid::text` key is valid only when the query is restricted to base
relation sources. A stream-table key must include the `pgt_` prefix. Missing
frontier entries still yield `0/0` from the Rust LSN accessors and `NULL` from
direct SQL JSONB extraction unless the caller already applies its established
fallback.

## Audited construction and lookup sites

| Area | Site | Result |
| --- | --- | --- |
| Canonical encoding and persisted map access | `src/version.rs` | Typed variants own encoding and parsing; base and stream convenience methods delegate to the typed API. Serialization retains the existing JSONB keys. Merge and restore comparisons preserve key identity without inferring source kind; `source_oids()` parses base keys and skips stream keys. |
| Refresh planning and DVM source windows | `src/dvm/diff.rs`, `src/dvm/mod.rs`, `src/refresh/codegen.rs`, `src/refresh/delta_stage.rs`, `src/refresh/merge/mod.rs`, `src/refresh/mod.rs`, `src/refresh/shadow_build.rs`, `src/refresh/shadow_catchup.rs`, `src/api/refresh_ops.rs`, `src/api/helpers.rs`, `src/scheduler/mod.rs` | Base and stream source access uses source-specific methods or `FrontierSourceKey`; direct encoded-string map lookups were removed. |
| CDC timestamp propagation and refresh history | `src/catalog.rs` | Change-buffer rows are resolved with their catalog `source_kind` and `source_id`; the typed key is passed to the grouped timestamp SQL builder. The builder accepts no arbitrary key strings. |
| Retention and garbage collection | `src/refresh/shadow_lifecycle.rs`, `src/refresh/codegen.rs`, `src/cdc/mod.rs` | GC helpers take a typed frontier key and bind its encoding for JSONB lookup. Base-source and stream-source cleanup pass their explicit variants. |
| Controller and centroid evidence | `src/scheduler/mod.rs`, `src/api/centroid_stage.rs` | Stream and base positions are read through typed/source-specific APIs; missing-key behavior is unchanged. |
| Snapshot restore | `src/api/snapshot.rs` | `snapshot_history_is_protected` returns before its SQL lookup unless every dependency is a `TABLE`, so `d.source_relid::text` is intentionally a base-only lookup. Unsupported mixed or stream dependencies continue to require reinitialization. |
| Recovery | `src/api/recovery.rs` | Recovery validates frontier LSN values without reinterpreting or rebuilding source keys. `Frontier::source_oids()` parses only decimal base keys and ignores stream keys. |
| Buffer diagnostics | `src/api/diagnostics.rs` | `shared_buffer_stats` reports base change buffers only; it builds a typed base key and binds the key and relation OID in its SQL lookup. |
| Regression and plan evidence | `tests/e2e_v104_conformance_tests.rs`, `tests/e2e_shadow_lifecycle_tests.rs`, `src/version.rs` tests | The unit test uses equal numeric IDs in both namespaces. The installed-extension regression passes Rust-encoded base and stream keys to SQL and checks mixed-source windows, retained slow-sibling history, one-row propagation, empty windows, and index bounds. The stream-table shadow pin test also uses the typed encoded key. |
| Other test SQL lookups | `tests/e2e_lsn_contract_tests.rs`, `tests/e2e_scheduler_tests.rs`, `tests/e2e_snapshot_consistency_tests.rs`, `tests/e2e_wal_receipt_recovery_tests.rs`, and base-source DVM/CDC tests | Base-only assertions use relation OIDs or `source_relid::text`; stream-table assertions explicitly use `pgt_` keys. These inspect persisted JSONB in SQL tests and do not construct production frontiers. No active SQL migration contains a frontier-key lookup. |

Buffer relation names such as `changes_pgt_<id>`, DVM placeholder tokens such
as `__PGS_PREV_LSN_pgt_<id>__`, and scheduler advisory lock keys also contain
`pgt_`, but they are not persisted frontier keys and are not part of this
encoding contract.

Historical generated migration snapshots under `sql/archive/` are left intact;
the extension's active SQL migration set has no frontier-key encoding logic.

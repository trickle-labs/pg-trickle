# B1.0a Frozen Witness Ledger — Semantic Equivalence, Typed Boundaries, and Retention Certification

## Scope and contract

- **PR**: #1889 (`feat/timescaledb-protected-trim-reconciliation`, **draft**)
- **Target milestone**: `v0.112.0` (B1.0a only; **not** public TRIM activation, **not** completion of Stage B1)
- **Public hypertable retention**: **Disabled** (TRIM, RETAIN, incremental TRIM, historical reconstruction, automatic delete-with-source, and managed source removal all remain disabled)
- **Source-driven contract**: External source removal occurs independently. `pg_trickle` reconciles the resulting live source via protected `FULL` reconstruction and may certify TRIM semantics **only** when protected evidence proves the required typed cutoff and complete-group equivalence.

## Independent reference oracles

- **Oracle A — Current live-source equivalence**: Evaluate the original defining SQL directly against the current live source relation. Verifies ordinary protected `FULL` reconstruction correctness.
- **Oracle B — Retention cutoff equivalence**: Evaluate an independent reference applying the typed cutoff predicate (`time_key >= cutoff`) to the **pre-removal** source contributions before grouping, aggregation, and NULL handling. Do not filter aggregate outputs by bucket label.

| Oracle A (live source) | Oracle B (cutoff) | Required interpretation |
|---|---|---|
| Matches | Matches | Potentially retention-certifiable, subject to all other proof gates |
| Matches | Differs | Ordinary recovery only; retention certification **rejected** |
| Differs | Matches | Runtime result defect; fail |
| Differs | Differs | Runtime result defect; fail |

## Certification prerequisites

1. Trusted extension-owned hypertable source identity (`TRUST_SQL`, `is_timescaledb_hypertable`).
2. Supported single non-null, non-generated, untransformed time dimension (`DATE`, `TIMESTAMP`, or `TIMESTAMPTZ`).
3. Valid persisted query identity (`query_hash`, raw dimension or trusted two-argument `time_bucket(interval, dim)` with constant `1 day` or `1 hour` width).
4. Valid prior per-consumer `TopologyBaseline` (`version = 1`, matching source/hypertable/dimension/attnum/type/query identities, valid finite bounds, finite creation times, no duplicate OIDs, no overlapping ranges). Missing baseline is unknown, never empty membership.
5. Authoritative current logical membership (`current_hypertable_chunk_oids` under protected lock).
6. Valid finite half-open typed ranges `[lower, upper)` (`lower < upper`, no overlap, no infinite bounds).
7. Complete-group removal and alignment (`added` and `changed` empty; cutoff aligned to group width; contiguous removed runs aligned on both ends; no overlap with live ranges).
8. No surviving contribution violating the cutoff contract (no live range with `lower < cutoff`).
9. Protected execution under `READ COMMITTED` with parent-first topology locks held through commit.
10. Exact Oracle A and Oracle B result agreement.
11. Safe consumer-specific baseline promotion only when certified (never on rejected proof or rolled-back transaction).

## Witness inventory (frozen before execution)

### S2 — Original March 2 / March 3 counterexample (`ExpiredRangeRemains`)

| ID | Type / Grouping | Mutation | Cutoff | Oracle A | Oracle B | Expected certification | Expected reason / baseline |
|---|---|---|---|---|---|---|---|
| C01 | `TIMESTAMPTZ`, `time_bucket('1 hour', ts)` | Drop `< 2024-03-01` while `2024-03-02` survives; evaluate against `2024-03-03` cutoff | `2024-03-03T00:00:00+00` | Matches | Differs (March 2 row excluded by Oracle B, present in live source) | Rejected (`incomplete`) | `ExpiredRangeRemains`; consumer baseline unchanged; peer consumer baseline & frontier unchanged; rollback leaves state unchanged; subsequent ordinary maintenance succeeds |

### S3 — Complete-group alignment (`A01`–`A15`)

| ID | Scenario | Proof layer | Expected disposition |
|---|---|---|---|
| A01 | One complete expired group removed | Installed-ext + Unit | Qualified (`covered_ranges` = 1 run) |
| A02 | Multiple adjacent complete expired groups removed | Installed-ext + Unit | Qualified (merged contiguous run) |
| A03 | Disjoint complete-group union removed | Unit | Qualified (2 disjoint runs) |
| A04 | Removed range ending exactly at cutoff (`upper == cutoff`) | Installed-ext + Unit | Qualified (half-open `[lower, upper)`) |
| A05 | Surviving range beginning exactly at cutoff (`lower == cutoff`) | Installed-ext + Unit | Preserved & qualified |
| A06 | Surviving fully expired range (`upper <= cutoff`) | Installed-ext + Unit | Rejected (`ExpiredRangeRemains`) |
| A07 | Surviving range crossing cutoff (`lower < cutoff < upper`) | Unit | Rejected (`ExpiredRangeRemains` in `prove_removed_groups`; `PartialChunk` in `analyze`) |
| A08 | Partial group removed (one of two chunks covering a bucket) | Unit | Rejected (`ExpiredRangeRemains` / `PartialGroup`) |
| A09 | Non-aligned cutoff | Installed-ext + Unit | Rejected (`PartialGroup`) |
| A10 | Removed range extends beyond cutoff (`upper > cutoff`) | Unit | Rejected (`PartialChunk`) |
| A11 | Entire source becomes empty with valid prior baseline | Installed-ext + Unit | Exact empty result; qualified |
| A12 | Empty eligible range / no affected group (no-op) | Unit | Qualified with 0 removed members (or `ExpiredRangeRemains` if live expired chunk exists) |
| A13 | Removed chunk followed by equivalent-looking reattachment (new OID or changed `creation_time`) | Unit | Rejected (`ContradictoryMetadata`) |
| A14 | New historical chunk survives before cutoff | Unit | Rejected (`ContradictoryMetadata` when added, `ExpiredRangeRemains` if already in baseline) |
| A15 | Transient historical chunk created and removed before refresh | Installed-ext (`W7` / B1.1a) | No ghost row; matches Oracle A; certification governed independently |

### S4 — Typed boundaries, calendar, and DST

| ID | Type / Grouping | Case | Expected disposition |
|---|---|---|---|
| T01 | `DATE`, raw & `time_bucket('1 day', d)` | Exact cutoff, `-1 day`, `+1 day`, month/year/leap-day (`2024-02-29`) | Exact Oracle A & B; qualified on complete aligned removal |
| T02 | `TIMESTAMP`, raw & `time_bucket('1 day' / '1 hour', ts)` | Microsecond boundary (`-1 us`, `0`, `+1 us`), leap-day | Exact Oracle A & B; qualified on complete aligned removal |
| T03 | `TIMESTAMPTZ`, raw & `time_bucket('1 day' / '1 hour', ts)` | Microsecond boundary, month/year/leap-day | Exact Oracle A & B; qualified on complete aligned removal |
| T04 | `TIMESTAMPTZ`, `time_bucket('1 day' / '1 hour', ts)` | Spring-forward & fall-back DST (`America/New_York`, `Europe/Oslo`) | Exact PostgreSQL/TimescaleDB oracle; 23h/25h local-day distinction preserved; tz-aware 3-arg overload rejected |
| T05 | `TIMESTAMPTZ` | Session time zone independence (`UTC`, `America/New_York`, `Pacific/Auckland`) | Persisted query identity and UTC half-open bounds invariant |
| T06 | All | Unsupported widths (`0`, `-1 hour`, `1 month`, `7 days`, mixed calendar+time, nonconstant, NULL) | Rejected (`UnsupportedBucket` / `constant` / `non-null interval`) |

### S5 — Source layout and trusted identity

| ID | Layout | Expected disposition |
|---|---|---|
| L01 | Authentic persistent hypertable, 1 supported time dim, NOT NULL, non-generated | Accepted candidate |
| L02 | Native heap, native inheritance, native declarative partition | Rejected (`UnsupportedDimension`) |
| L03 | Integer time dimension (`bigint`), additional hash dimension, generated/transformed dim | Rejected (`UnsupportedDimension`) |
| L04 | Untrusted lookalike metadata (renamed/shadowed `chunks` view, missing SELECT privilege) | Rejected (`TRUST_SQL = false`) |
| L05 | Unreadable / contradictory / missing chunk metadata or duplicate member OID | Rejected (`MissingRange` / `AmbiguousMetadata` / `ContradictoryMetadata`) |

### S6 — Query identity and aggregate semantics

| ID | Query shape | Expected disposition |
|---|---|---|
| Q01 | Raw dim or trusted 2-arg `time_bucket('1 day'/'1 hour', dim)` | Accepted |
| Q02 | Competitor/shadowed `time_bucket`, 3/4/5-arg overloads, origin, offset, timezone, transformed dim, nonconstant width, NULL width | Rejected |
| Q03 | Exact aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, nullable inputs) | Exact Oracle A & Oracle B match across pre- and post-removal states |

### S7 — Baseline identity and promotion matrix

| ID | Baseline condition | Expected disposition |
|---|---|---|
| B01 | Valid prior baseline + qualified proof | `group_proof.status = "qualified"` |
| B02 | Missing baseline | `None` (unknown; no inferred prior membership) |
| B03 | Legacy `version != 1` | Rejected (`ContradictoryMetadata`) |
| B04 | Stale `source_oid`, `hypertable_id`, `dimension_id`, `dimension_attnum`, `type_oid`, or `query_hash` | Unit: rejected (`ContradictoryMetadata`). Installed-ext protected hook (updated after initial ARM64 TS 2.31.2 run): fails closed with error `hypertable TRIM source or grouping query changed during protected recovery` and leaves baseline unchanged (stricter than returning `incomplete`) |
| B05 | Malformed bound (`i64::MAX`, type mismatch) or non-finite `creation_time` | Rejected (`InvalidRange` / `ContradictoryMetadata`) |
| B06 | Duplicate member OID or overlapping baseline ranges | Rejected (`ContradictoryMetadata` / `Overlap`) |
| B07 | Unqualified ordinary FULL recovery (`ExpiredRangeRemains`) | Baseline **not** promoted |
| B08 | Aborted/rolled-back protected action | No durable baseline promotion |
| B09 | Peer consumer isolation | Promoting or failing consumer A leaves consumer B baseline & frontier unchanged |

### Required installed-extension matrix

All applicable installed-extension witnesses execute on:

- PostgreSQL 18.7 / TimescaleDB 2.31.2 (`linux/amd64`, `linux/arm64`)
- PostgreSQL 18.7 / TimescaleDB 2.32.1 (`linux/amd64`, `linux/arm64`)
- PostgreSQL 18.7 / TimescaleDB 2.32.3 (`linux/amd64`, `linux/arm64`)

With native PostgreSQL controls and PR 3C regressions preserved from the reconciled baseline.

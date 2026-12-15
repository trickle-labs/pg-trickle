# Maintaining Centroids with pgVectorMV

> **Status:** Vector aggregates are experimental and disabled by default. The
> `attach_embedding_outbox` integration is **Beta**. See the
> [support summary](../SUPPORT_SUMMARY.md) for capability-specific maturity.

**pg_trickle** — F4: pgVectorMV incremental vector aggregate operators

## Overview

AI and RAG pipelines frequently compute per-entity centroid vectors for
retrieval, clustering, or personalized ranking. Recomputing centroids from
scratch on every refresh is expensive — `O(N)` in the number of source rows
rather than `O(delta)`.

pgVectorMV adds vector-aware aggregate support to the DVM engine. Stream
tables computing `avg(embedding)` or `sum(embedding)` over a
[pgvector](https://github.com/pgvector/pgvector) `vector` column are
maintained correctly under differential refresh.

## Prerequisites

pg_trickle targets PostgreSQL 18. **pgvector 1.0.0** is the recommended
deployment version (see the [0.8.7 vs 1.0.0 qualification report](../../benchmarks/pgvector/results/2026-12-12-pgvector-1.0.0-qualification-amd64/README.md));
**0.8.7** remains the minimum supported release, and the compatibility matrix
qualifies both **0.8.7 and 1.0.0**.
Versions 0.8.1 through 0.8.6 are no longer supported or actively qualified:
upgrade to a supported release and consult the
[pgvector changelog](https://github.com/pgvector/pgvector/blob/master/CHANGELOG.md)
for index, aggregate and security fixes. This is a support policy, not a
runtime version check. The 1.0.0 release contract requires the functional
release cases, the exact-package live-RAG/centroid/subscription matrices, and a
persisted 0.8.7-to-1.0.0 upgrade witness. Support claims depend on passing
qualification for the exact candidate; this is not a blanket claim for untested
versions.

When upgrading, follow the [upstream 1.0 upgrade notes](https://github.com/pgvector/pgvector/blob/v1.0.0/README.md#10):
install the matching PostgreSQL 18 binaries first, restart the server with the
new binaries, then run `ALTER EXTENSION vector UPDATE TO '1.0.0';` in each
database. Back up and test the upgrade in a representative environment.
Upstream does not prescribe a blanket index rebuild for 1.0; validate existing
indexes and follow upstream maintenance guidance for your installation.
HNSW iterative scans now default to `strict_order` (substantially improving
filtered recall@K, with extra scan work on selective filters); for
distance-filtered queries (`WHERE embedding <-> q < threshold`), use a
`MATERIALIZED` CTE with the distance filter outside, or explicitly set
`hnsw.iterative_scan = off` for the 0.8.7 behavior. IVFFlat probes now default
to `-1` (`sqrt(lists)`); set `ivfflat.probes = 1` to restore the old default.
Review `effective_io_concurrency` for PostgreSQL 18 asynchronous index I/O
(`io_method = worker`). On pgvector 1.0.0+, `vector_dims(sparsevec)` is also
available in differential stream table queries.
Use the explicit Bookworm tag when keeping a Bookworm-based Docker deployment;
the unsuffixed 1.0 tags use Trixie. These are operational considerations,
not changes to pg_trickle's experimental aggregate or centroid guarantees.

```sql
-- Install pgvector extension
CREATE EXTENSION IF NOT EXISTS vector;

-- Enable pgVectorMV in pg_trickle (Suset privilege required)
ALTER SYSTEM SET pg_trickle.enable_vector_agg = on;
SELECT pg_reload_conf();
```

## Example: User-taste centroid for RAG personalization

```sql
-- Source table: document embeddings per user
CREATE TABLE user_embeddings (
    id        BIGSERIAL PRIMARY KEY,
    user_id   INT NOT NULL,
    doc_id    BIGINT NOT NULL,
    embedding vector(3) NOT NULL
);

-- Stream table: per-user centroid (incremental avg)
SELECT pgtrickle.create_stream_table(
    'user_centroid',
    $$
        SELECT user_id, avg(embedding) AS centroid
        FROM user_embeddings
        GROUP BY user_id
    $$,
    schedule => '5s',
    refresh_mode => 'DIFFERENTIAL'
);

-- HNSW index on the centroid for fast ANN search
CREATE INDEX user_centroid_hnsw_idx
    ON user_centroid USING hnsw (centroid vector_cosine_ops);
```

Now when documents are inserted or updated, `pg_trickle` re-aggregates only
the affected user groups (group-rescan strategy), leaving unchanged groups
untouched.

```sql
-- Insert new document embedding for user 42
INSERT INTO user_embeddings (user_id, doc_id, embedding)
VALUES (42, 999, '[0.1, 0.2, 0.3]');

-- Next scheduled refresh (or manual):
SELECT pgtrickle.refresh_stream_table('user_centroid');

-- Query: nearest users to a query embedding
SELECT user_id, centroid <=> '[0.05, 0.15, 0.25]'::vector AS distance
FROM user_centroid
ORDER BY centroid <=> '[0.05, 0.15, 0.25]'::vector
LIMIT 10;
```

## Example: Cluster sum for IVF index maintenance

```sql
CREATE TABLE doc_embeddings (
    id         BIGSERIAL PRIMARY KEY,
    cluster_id INT NOT NULL,
    embedding  vector(3) NOT NULL
);

SELECT pgtrickle.create_stream_table(
    'cluster_sum',
    $$
        SELECT cluster_id,
               sum(embedding)  AS vec_sum,
               count(*)        AS doc_count
        FROM doc_embeddings
        GROUP BY cluster_id
    $$,
    schedule => '1m',
    refresh_mode => 'DIFFERENTIAL'
);
```

## Refresh strategy

By default, the implementation uses the **group-rescan strategy** for vector
aggregates: an insert, delete or update re-aggregates affected groups using
pgvector's native `avg(vector)` or `sum(vector)`. For supported query shapes,
the group filter is pushed into the source query; other shapes may need to
recompute more of the defining query. Inspect the actual plan and workload
before relying on a particular cost.

The rescan does not accumulate a running vector sum across refreshes. Floating
point aggregation can still depend on input order, so a fresh FULL refresh and
a group rescan are not guaranteed to be bit-identical. The packaged regression
tests include cancellation, NULLs and repeated mutations, and compare each
component with native AVG using an absolute tolerance of `1e-5` plus a relative
tolerance of `1e-6`; those tests are evidence for their inputs, not a universal
error bound. A float32 `sum(vector)` can lose contributions that native AVG's
double-precision state retains.

Eligible fixed-dimension `avg(vector)` queries can opt into experimental
algebraic state with `pg_trickle.enable_centroid_state`, in addition to
`enable_vector_agg`. It is disabled by default and does not apply to SUM.
Its admission, fallback, recovery and numerical limits are described in the
[configuration reference](../CONFIGURATION.md#pg_trickleenable_centroid_state).
Inspect refresh history for the strategy actually used; enabling the setting
does not guarantee that a particular refresh uses algebraic maintenance.

## Distance operators and ANN queries

Row-local distance projections and predicates are distinct from maintaining a
global nearest-neighbor ranking. A fixed-pivot distance can be evaluated on
changed rows; support still depends on the complete query and its expressions.
Inspect the effective refresh mode rather than assuming an operator forces FULL.
For `ORDER BY ... LIMIT`, the Top-K path re-evaluates the complete ordered
query on refresh; it is not an incremental ANN graph. See the
[Top-K contract](../SQL_REFERENCE.md).

```sql
-- Explicit FULL refresh for a bounded nearest-neighbor result
SELECT pgtrickle.create_stream_table(
    'nearest_docs',
    $$
        SELECT id, embedding
        FROM doc_embeddings
        ORDER BY embedding <-> '[0.1, 0.2, 0.3]'::vector
        LIMIT 20
    $$,
    refresh_mode => 'FULL'
);
```

## Monitoring

```sql
-- Inspect completed refreshes and the strategy actually used.
SELECT t.pgt_name, h.action, h.merge_strategy_used, h.was_full_fallback,
       h.duration_ms, h.refresh_reason_detail
FROM pgtrickle.pgt_stream_tables t
JOIN pgtrickle.pgt_refresh_history h USING (pgt_id)
WHERE t.pgt_name IN ('user_centroid', 'cluster_sum')
  AND h.status = 'COMPLETED'
ORDER BY h.refresh_id DESC;
```

## Cookbook: centroid similarity search

Bind `$1` to a user ID. This example searches the `user_embeddings` table
created above; production applications can search a separate document corpus.

```sql
-- Find documents similar to a user's taste centroid
WITH user_vec AS (
    SELECT centroid FROM user_centroid WHERE user_id = $1
)
SELECT d.doc_id, d.embedding <=> (SELECT centroid FROM user_vec) AS distance
FROM user_embeddings d
ORDER BY d.embedding <=> (SELECT centroid FROM user_vec)
LIMIT 10;
```

## See also

- [pgvector documentation](https://github.com/pgvector/pgvector)
- [PGVECTOR_TOOLING_LANDSCAPE.md](../../blog/pgvector-tooling-landscape.md) — pg_trickle in the pgvector ecosystem
- [Incremental pgvector](../../blog/incremental-pgvector.md)
- [HNSW recall distribution drift](../../blog/hnsw-recall-distribution-drift.md)

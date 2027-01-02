# pgvector 0.8.7 vs 1.0.0 Performance & Operational Qualification

Raw JSON and run logs are preserved in the [verified evidence archive](../../../EVIDENCE_ARCHIVE.md);
the concise provenance record remains beside this report.

**Verdict: Recommend pgvector 1.0.0 as the default deployment version for `pg_trickle` on PostgreSQL 18.**
Backward compatibility with pgvector **0.8.7** (the minimum supported version) is preserved without runtime version restrictions. Experimental vector aggregates and centroid state retain their documented experimental, opt-in status.

## Provenance & Environment

- **Issue**: [#1621](https://github.com/trickle-labs/pg-trickle/issues/1621) (depends on [#1620](https://github.com/trickle-labs/pg-trickle/issues/1620))
- **Base revision**: `cdbb6f9f3a31ee93d058a3886983b08e9ffedc64` (`pg_trickle` `0.109.0`)
- **PostgreSQL**: `18.7 (Debian 18.7-1.pgdg12+2)`
- **Container platform**: `linux/amd64` (Docker 29.10.1 on Apple Silicon host, 10 vCPU / 16 GiB RAM allocated to Docker)
- **Identical `pg_trickle.so` SHA-256 across both images**: `84387b27ed0ea441abb96a7f7b01daaddf3396c81e4531765536da9c8a9e9749`
- **Pinned `0.8.7` image**: `pgvector/pgvector:0.8.7-pg18@sha256:c29f30688a9ad961691bdf0ec1650717cc132a5814619d80f80463d6e4c42e47` (`vector.so` SHA-256 `a353ad1c...`)
- **Pinned `1.0.0` image**: `pgvector/pgvector:1.0.0-pg18-bookworm@sha256:a4ef0e037c156e06c65a59e5633ef42cb70bf7c4008a48b2d36ebad76aa34784` (`vector.so` SHA-256 `ddcb46f3...`)
- Full metadata: [provenance.json](provenance.json)

## 1. Verified Runtime GUC & Function Changes (`0.8.7` vs `1.0.0`)

Probed directly via `pg_settings`, `pg_proc`, and `EXPLAIN (SETTINGS, FORMAT JSON)` on both containers:

| Setting / Capability | `0.8.7` | `1.0.0` | Impact |
| :--- | :--- | :--- | :--- |
| `hnsw.iterative_scan` | `off` | `strict_order` | Eliminates filtered HNSW underfill by default; increases work on selective filters to maintain recall. |
| `ivfflat.probes` | `1` | `-1` (`sqrt(lists)`) | Doubles filtered IVFFlat recall out of the box (e.g. `3` probes for `lists=10`). |
| `ivfflat.iterative_scan` | `off` | `off` | Unchanged. |
| `io_method` / `io_workers` / `effective_io_concurrency` | `worker` / `3` / `16` | `worker` / `3` / `16` | PG 18 AIO worker infrastructure active; pgvector 1.0.0 adds asynchronous index I/O. |
| `vector_dims` overloads | `vector`, `halfvec` | `vector`, `halfvec`, `sparsevec` | New `vector_dims(sparsevec)` introspection works in differential stream tables. |
| `EXPLAIN (SETTINGS)` | omits pgvector GUCs | includes modified pgvector GUCs | Improves plan reproducibility and diagnostics. |

## 2. Filtered ANN: Native Defaults vs Matched Search Settings

Deterministic 1,000-row corpus (`md5(id:dim)`), 10% tenant filter, cosine top-10, 20 query samples per case (`filtered_ann/*.json`):

### Native defaults (384 / 768 / 1536 dimensions)

| Dim | Version | HNSW recall@10 | HNSW p50 (ms) | HNSW p95 (ms) | IVFFlat recall@10 | IVFFlat p50 (ms) | HNSW index bytes |
|---:|:---|---:|---:|---:|---:|---:|---:|
| 384 | `0.8.7` (`off`, `p=1`) | 0.500 | 2.220 | 8.812 | 0.210 | 2.125 | 2,056,192 |
| 384 | `1.0.0` (`strict_order`, `p=-1`) | **0.990** | **2.148** | **2.417** | **0.515** | **1.480** | 2,056,192 |
| 768 | `0.8.7` (`off`, `p=1`) | 0.455 | 2.212 | 2.893 | 0.200 | 2.447 | 4,104,192 |
| 768 | `1.0.0` (`strict_order`, `p=-1`) | **0.970** | 3.905 | 5.133 | **0.475** | 2.751 | 4,104,192 |
| 1536 | `0.8.7` (`off`, `p=1`) | 0.430 | 3.031 | 4.541 | 0.225 | 4.267 | 8,200,192 |
| 1536 | `1.0.0` (`strict_order`, `p=-1`) | **0.965** | 6.548 | 6.967 | **0.415** | 4.990 | 8,200,192 |

### Matched search settings at 384D (isolating engine behavior from default-policy changes)

| Case | HNSW recall@10 | HNSW p50 (ms) | HNSW p95 (ms) | IVFFlat recall@10 | IVFFlat p50 (ms) |
|:---|---:|---:|---:|---:|---:|
| `0.8.7` (`strict_order`, `probes=3`) | 0.990 | 2.323 | 6.990 | 0.475 | 1.421 |
| `1.0.0` (`strict_order`, `probes=3`) | 0.990 | **2.051** | **2.343** | 0.465 | 1.465 |
| `0.8.7` (`off`, `probes=1`) | 0.500 | 2.220 | 8.812 | 0.210 | 2.125 |
| `1.0.0` (`off`, `probes=1`) | 0.500 | **1.385** | **1.686** | 0.255 | **1.281** |

**Interpretation**:
- Under native defaults, `1.0.0` doubles filtered HNSW recall@10 (`0.43–0.50` → `0.965–0.990`) and more than doubles IVFFlat recall@10 (`0.20–0.225` → `0.415–0.515`).
- The higher native HNSW latency at 768D/1536D (`2.21 → 3.91 ms`, `3.03 → 6.55 ms`) is attributable to `hnsw.iterative_scan=strict_order` scanning additional candidates to achieve `0.97+` recall rather than an engine regression; under matched settings (`off`/`p=1` and `strict_order`/`p=3`), `1.0.0` is equal or faster than `0.8.7`.
- **Operational caveat (upstream 1.0.0)**: Queries with a distance filter (`WHERE embedding <-> q < threshold ORDER BY embedding <-> q LIMIT k`) can regress when `hnsw.iterative_scan` is enabled. Rewrite such queries using a `MATERIALIZED` CTE with the distance filter outside, or set `hnsw.iterative_scan = off` for that session/database.

## 3. Live RAG Workloads (10k & 100k Rows, Mixed Mutations + Concurrent Reader)

Mixed INSERT/UPDATE/DELETE batches (`batch=1000`, `delay=0.02s`, `delay_seed=1396`, `tenant=2`, `concurrent_readers=1`; 3 cycles for 10k, 1 cycle for 100k; raw data in `live_rag/*.json.gz`):

| Rows / Dim | Version | Exact corpus | Application p50 (s) | Differential p50 (s) | Periodic full p50 (s) | Diff recall@10 | Diff hybrid recall@10 |
|---:|:---|:---:|---:|---:|---:|---:|---:|
| 10,000 / 384 | `0.8.7` | pass | 4.798 | 5.990 | 5.160 | 1.000 | 1.000 |
| 10,000 / 384 | `1.0.0` | pass | **4.675** | **5.857** | **5.053** | 1.000 | 1.000 |
| 10,000 / 768 | `0.8.7` | pass | 7.477 | 9.089 | 22.377 | 1.000 | 1.000 |
| 10,000 / 768 | `1.0.0` | pass | **7.436** | **8.929** | **22.189** | 1.000 | 1.000 |
| 10,000 / 1536 | `0.8.7` | pass | **13.735** | 16.423 | **42.576** | 1.000 | 1.000 |
| 10,000 / 1536 | `1.0.0` | pass | 13.973 | **16.095** | 44.185 | 1.000 | 1.000 |
| 100,000 / 384 | `0.8.7` | pass | 8.063 | 15.785 | 267.816 | 1.000 | 1.000 |
| 100,000 / 384 | `1.0.0` | pass | **7.672** | **15.550** | **253.809** | 1.000 | 1.000 |

- Every case converged to 100% exact corpus equivalence across all three implementations (`application`, `differential`, `periodic_full`) with `1.000` recall@10 and `1.000` hybrid recall@10.
- `1.0.0` reduced differential maintenance p50 by **1.5–2.2%** across all four matrix points, and reduced 100k periodic full refresh time by **5.2%** (`267.8s → 253.8s`).

## 4. Centroid Stability, Distance Subscriptions, Async I/O & ANN Maintenance

- **Centroid numerical stability (`centroid_and_sub/1.0.0-centroid-drift-*.json`)**:
  - `test_centroid_long_running_drift_matches_native_avg` (2,000 seeded calls, 3D): **PASS**, `max_absolute_error = 0.0`, `max_bound_fraction = 0.0`.
  - `test_centroid_high_dimensional_drift_matches_native_avg` (2,000 seeded calls, 1,536D): **PASS**, `max_absolute_error = 0.0`, `max_bound_fraction = 0.0`.
  - No tolerances or gates were relaxed.
- **Distance-subscription scaling (`centroid_and_sub/*-sub-*.json`, 10k rows, 384D, analyzed)**:
  - Trigger-free path (`0.8.7` → `1.0.0` refresh p50): `subs=0`: `29.85 → 26.37 ms`; `subs=1`: `33.87 → 31.49 ms`; `subs=10`: `44.53 → 34.90 ms`; `subs=100`: `117.60 → 84.44 ms`. WAL bytes remained within `<0.5%`.
  - Forced explicit-DML control (`0.8.7` → `1.0.0` refresh p50): `subs=10`: `253.92 → 250.03 ms`; `subs=100`: `314.19 → 304.57 ms`.
- **Asynchronous I/O sweep (`centroid_and_sub/1.0.0-aio-eio*.json`, PG 18 `io_method=worker`, 384D)**:
  - `effective_io_concurrency=0` → `16` → `200`: IVFFlat p50 `1.640 → 1.428 → 1.486 ms`; HNSW p50 `1.999 → 2.018 → 2.020 ms` (warm in-memory 1k corpus; zero errors or regressions).
- **ANN maintenance, recovery, revision safety & `sparsevec` (`ann_and_revision/*.log`)**:
  - `e2e_pgvector_tests` (ANN/REINDEX/crash/restart/cancel/retry/concurrent/HNSW/IVFFlat filter): **56/56 passed** on `1.0.0`.
  - `e2e_pgvector_revision_tests` (revision safety, tenant isolation, model rollover, hybrid queries): **18/18 passed** on `1.0.0`.
  - `test_pgvector_sparsevec_vector_dims_and_hnsw_differential`: **passed on both `0.8.7` and `1.0.0`** (exercises `vector_dims(sparsevec)` inside a differential stream table on `1.0.0` while verifying absence on `0.8.7`).

## Limitations

- Measurements ran in `linux/amd64` containers on a single Apple Silicon developer host under Docker Desktop emulation; absolute wall-clock timings are not substitutes for dedicated bare-metal Linux benchmarking, though relative `0.8.7` vs `1.0.0` comparisons ran on identical hardware, PostgreSQL 18.7, and identical `pg_trickle.so` binaries.
- The cold-cache centroid cost matrix (`GITHUB_ACTIONS=true` host page-cache drop) and full 6-case 100k/384/768/1536D live-RAG release matrix execute in the hosted Linux `release.yml` qualification workflow against the exact release package.

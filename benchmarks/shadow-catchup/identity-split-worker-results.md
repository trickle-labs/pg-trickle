# Keyed UNION ALL catch-up identity split

## Candidate and method

The installed-extension worker comparison ran against `b16c5a60a1e918ed6a2ad63e0b377aeb0f4d119f` on PostgreSQL 18.7. The locally built `pg_trickle_e2e` image manifest was `sha256:9d445b7f4869218835d3d94453b2f7d5d9a373865444dc2680a44010e3d698a6`.

The experimental dispatch remained explicitly off in general-purpose workers. The experimental worker enabled `pg_trickle.shadow_experimental_sparse_catchup` for a keyed, row-wise `UNION ALL` projection whose direct projections preserve every source primary key. Both workers kept the same writer fences, complete CDC windows, DVM, transaction and frontier advancement. The optimized worker partitions the already generated signed output by `__pgt_row_id`: singleton identities pass through unchanged, while repeated identities use the existing representation-sensitive image ranking and signed-multiset logic. Shadow application continues through the existing keyless signed-multiset path.

Each database started with 10,000 rows per source and 4,096-byte payloads. Three matched rounds each captured 4,000 inserts, 100 updates (200 signed images), and 50 deletes, for 4,250 staged images. Pair order alternated. After every round, both results passed the exact row-ID and output-column oracle against the defining query.

## Matched round results

Times are milliseconds; temporary storage and WAL are deltas for the catch-up round. Memory is the sampled peak container usage.

| Round | Worker | CDC stage | DVM generation | Delta materialization | Shadow apply | Round total | Temp bytes | WAL bytes | Peak memory bytes | Applied rows |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | General | 14 | 16 | 38 | 19 | 107 | 16,460,000 | 7,721,937 | 190,106,828 | 4,250 |
| 1 | Identity split | 15 | 16 | 34 | 19 | 105 | 16,460,000 | 7,722,093 | 189,267,968 | 4,250 |
| 2 | General | 13 | 14 | 39 | 21 | 106 | 16,460,000 | 8,453,135 | 203,528,601 | 4,250 |
| 2 | Identity split | 14 | 13 | 35 | 21 | 103 | 16,460,000 | 8,495,931 | 202,689,740 | 4,250 |
| 3 | General | 22 | 14 | 39 | 18 | 112 | 16,460,000 | 9,253,221 | 217,998,950 | 4,250 |
| 3 | Identity split | 17 | 14 | 34 | 18 | 107 | 16,460,000 | 9,253,195 | 214,958,080 | 4,250 |

Medians were 107 ms general versus 105 ms experimental for the complete round, and 39 ms versus 34 ms for delta materialization. That is a 12.8% reduction in this materialization slice and a 1.9% reduction in round time. Effective throughput was 39,720 versus 40,476 applied rows/s, also 1.9%. Median temporary I/O was unchanged at 16.46 MB; median WAL changed from 8,453,135 to 8,495,931 bytes (+0.5%). Median sampled memory changed from 203,528,601 to 202,689,740 bytes (-0.4%).

The materialization result is repeatable across these three rounds; the end-to-end difference is small. The raw wide DVM result and temporary I/O remain, so this path only avoids image ranking and signed weighting for singleton identities. It does not establish the 11,000 rows/s full-scale target or sustained processing surplus.

## Reproduction and decision

The focused installed-extension test (zero retries) is:

```sh
scripts/run_e2e_tests.sh --test e2e_shadow_full_tests --retries 0 --no-fail-fast --no-capture test_shadow_full_experimental_keyed_union_identity_split_worker
```

The test builds separate matched PostgreSQL instances, alternates run order, reports round timings, temp bytes, WAL and sampled memory, and checks exact output after each round. It is bounded and does not activate or run the qualification profile.

This is a useful materialization reduction, but the end-to-end gain is too small and the fixture too small to justify another full-scale qualification. Keep the experimental GUC off by default and retain the existing qualification blockers. A larger improvement must reduce raw wide delta production or temporary work before attempting qualification.

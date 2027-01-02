# Window partition matching benchmark (#1676)

This directory preserves the actual nested execution plans, per-run samples,
profile lines, buffers, WAL and temporary I/O observations from the installed
extension comparison. The full eight-cell matrices are in
[baseline.json](baseline.json) and [candidate.json](candidate.json).

## Reproduction

Both packages ran on PostgreSQL 18.7 amd64 under Docker with the same workload
and settings: 100,000 source/stored rows, 10,000 groups, `row_number()` by
`grp`, changed partition counts of 1, 16, 128 and 512, with and without the
stored-table `grp` index. Each cell had one warm-up and three measured refreshes.
The harness asserted `action = DIFFERENTIAL`, no FULL fallback and exact
two-way `EXCEPT ALL` after every cell. No join planner settings were forced;
`enable_nestloop`, `enable_hashjoin` and `enable_mergejoin` were all `on`,
`shared_buffers=128MB`, `work_mem=256MB`, and `random_page_cost=4`.

Run the ignored matrix test with each package by setting the following variables
and then using the command shown:

```sh
PGS_E2E_IMAGE=<baseline-or-candidate-image> \
PGS_E2E_PLATFORM=linux/amd64 \
PGT_WINDOW_MATCH_IMAGE_ID=<image-manifest-sha256> \
PGT_WINDOW_MATCH_PACKAGE_COMMIT=<package-source-commit> \
PGT_WINDOW_MATCH_SO_SHA256=<installed-pg_trickle.so-sha256> \
PGT_WINDOW_MATCH_EVIDENCE=<output-json-path> \
scripts/run_e2e_tests.sh --test e2e_window_tests bench_window_partition_matching_1676 \
  --run-ignored all --retries 0 --no-fail-fast --no-capture -j 1
```

The release-wide performance baseline is the published v0.109.0 package at
`572b18dbba6aa612919a00d7d442278c1ed88d8c`. This focused before/after matrix
uses the immediate pre-#1676 package at `3287bfed4234b948c6c32ed30e8bd1576af5d944`;
its `src/dvm/` code is unchanged from v0.109.0 and it also contains the
separately measured polling optimization. This keeps the window comparison
focused on the changed DVM path while retaining the published release as the
cross-release reference.

The baseline package came from `3287bfed4234b948c6c32ed30e8bd1576af5d944`
(image manifest `sha256:079b95d1d00d136d0fb60aaa84f53276009296e9b693606a1c20d91379c56cc6`,
installed library SHA-256
`43c647af9680523f63d28f2d263df5afd9c2d16b724ebeec393f58b31c134545`). The
candidate package came from
`c71ee20f38bd1081c27cafaa9e2872b69adc1d46` (image manifest
`sha256:2d63725d15998383a0729614a7cbda33cf19b4bbcf731257ae770763a61c1883`,
installed library SHA-256
`b331b0334f48985788d698a3af2b41f1e6846f3f44e66fce18e74618dc9b431c`). Both
reported extension version `0.110.0`.

## Median results

Refresh and materialization times are milliseconds. Materialization is the
median of the three measured `[PGS_PROFILE]` lines. The 512-partition cells use
the pipeline-cursor path and do not emit a separate materialization profile;
their end-to-end refresh time and complete plan remain recorded in the JSON.

| Changed partitions | No index: total baseline → candidate | Materialization baseline → candidate | With index: total baseline → candidate | Materialization baseline → candidate |
|---:|---:|---:|---:|---:|
| 1 | 62.5 → 68.4 (+9.5%, +5.9 ms) | 30.3 → 29.4 | 72.3 → 59.7 (−17.3%) | 29.1 → 28.6 |
| 16 | 204.5 → 63.4 (−69.0%) | 163.6 → 29.3 | 201.4 → 58.6 (−70.9%) | 165.9 → 28.0 |
| 128 | 1185.6 → 66.8 (−94.4%) | 1147.5 → 31.7 | 1200.0 → 67.4 (−94.4%) | 1158.8 → 31.0 |
| 512 | 4901.5 → 102.6 (−97.9%) | streamed; no separate profile | 4818.8 → 110.1 (−97.7%) | streamed; no separate profile |

The 1-partition, no-index case is 5.9 ms slower (9.5%) in this run. The same
case with the index is faster. This small-key overhead is below 10%; all
multi-partition cells improved substantially.

Median WAL bytes (baseline → candidate) by changed partition count were
95,936 → 55,776; 66,208 → 65,872; 138,960 → 140,176; and 365,368 → 322,912
without the index. With the index they were 55,176 → 55,152; 70,184 → 67,288;
151,088 → 149,192; and 416,648 → 362,320. Median temporary bytes were zero
in every cell. One candidate 128-partition/no-index sample recorded 2,015,232
temporary bytes; all other measured samples recorded zero.

## Preserved actual plans

For 128 changed partitions with the index, the baseline installed-extension
plan selected the old rows through a nested-loop semi join:

```text
Nested Loop Semi Join (actual rows=1280 loops=1)
  Join Filter: NOT (st.grp IS DISTINCT FROM cp_1.grp)
  Rows Removed by Join Filter: 12717440
  Seq Scan on wm1676_st st (actual rows=100000 loops=1)
  CTE Scan on __pgt_cte_win_parts_6 cp_1 (actual rows=127.19 loops=100000)
Nested Loop Anti Join (actual rows=1152 loops=1)
  Rows Removed by Join Filter: 303040
Nested Loop Semi Join (actual rows=128 loops=1)
  Rows Removed by Join Filter: 8128
```

The candidate selected a hash semi join and hash anti joins while retaining
exact `IS NOT DISTINCT FROM` filters after hash matching:

```text
Hash Semi Join (actual rows=1280 loops=1)
  Hash Cond: hash_record_extended(ROW(st.grp)) = hash_record_extended(ROW(cp_1.grp))
  Join Filter: NOT (st.grp IS NOT DISTINCT FROM cp_1.grp)
  Seq Scan on wm1676_st st (actual rows=100000 loops=1)
  CTE Scan on __pgt_cte_win_parts_6 cp_1 (actual rows=128 loops=1)
  Hash memory: 13kB
Hash Anti Join (actual rows=1152 loops=1)
  Join Filter: NOT (d2.id IS DISTINCT FROM o.id)
  Hash memory: 18kB
Hash Right Semi Join (actual rows=128 loops=1)
  Join Filter: NOT (d_1.grp IS DISTINCT FROM cp.grp)
  Hash memory: 15kB
```

The baseline rejected 12,717,440 partition candidates, 303,040 survivor
candidates and 8,128 delta-membership candidates. The candidate plan reported
no rejected join pairs and scanned the 100,000 stored rows once. Full raw plans
for all 16 baseline/candidate cells are preserved in the JSON files above.

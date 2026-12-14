# Historical packaged workload evidence for issue #1671

This report summarizes completed heavy jobs from [run 49333868630](https://github.com/trickle-labs/pg-trickle/actions/runs/49333868630) on candidate `067354d2f32e7e255fe9e1325feb94afbe6ac05b`. The overall qualification failed in other jobs. These measurements are not qualification of the later candidate or a before/after comparison.

The retained raw artifacts are named `qualification-evidence-heavy-*` in that run and are also copied locally under `artifacts/issue-1671-release-067/`. All 66 installation observations report matching candidate and installed payload digests of `97ba068c8b1903eb17c5eaaf6fa574be6c5495955c3982a9f58924f0212feb78` and package archive digest `81e280f0c89efb141f20cac10b7d374abb0be8fdb1506f8d8c566bb43ddf5fad`. The separate live-RAG case attestations use a different payload digest scheme and report `bef632acb69e68ce1b919ef4ccdb0dbca455e7dd426a7b0a337a84be8c823531`; do not compare those digests as if they were interchangeable. The workload reports below use pgvector 1.0.0. Requalify the accepted candidate and measure pgvector 0.8.7 separately.

## Live RAG

Each case used three mixed-workload cycles of 1,000 changes with one concurrent reader. Initial corpora were reported equal for all three approaches, and the 18 recorded differential refreshes completed without full fallback using `explicit_dml_exact_join`. These are medians of three maintenance durations in seconds; the last column divides the differential median by the application-managed median.

| Documents | Dimensions | Application p50 | Differential p50 | Ratio of medians |
|---:|---:|---:|---:|---:|
| 10,000 | 384 | 0.930 | 1.211 | 1.30 |
| 10,000 | 768 | 1.786 | 1.898 | 1.06 |
| 10,000 | 1536 | 3.142 | 2.885 | 0.92 |
| 100,000 | 384 | 4.892 | 6.067 | 1.24 |
| 100,000 | 768 | 6.694 | 7.494 | 1.12 |
| 100,000 | 1536 | 6.331 | 6.657 | 1.05 |

Durations include client process startup, and the approaches run serially in rotating order. This table compares approaches within one candidate workload, not versions of pg_trickle. Three samples are insufficient for stable tail-latency claims; retain the raw data and repeat on isolated equivalent runners before drawing conclusions about regressions or improvement. Application-managed and general-purpose maintenance perform different work.

## Centroid cost and subscriptions

The three centroid shards report 18 cases in total: 5,000 rows, dimensions 384/768/1536, one-row and 2,500-row rewrites, and warm, cold, and concurrent-writer modes. Each case records three warmups and 20 measured rounds across four group shapes and three requested strategies, for 4,320 recorded observations. Across them the recorded algebraic requests used `centroid_algebraic` 1,152 times, group-rescan rebase 108 times, and pipeline fallback 180 times. Differential requests used merge and pipeline 720 times each; FULL was recorded 1,440 times. The report records `STATE_REJECTED` 108 times and `STATE_UNBOUND` 180 times. These are observations of an earlier candidate, not evidence that all fallback transitions satisfy the later harness's stricter checks.

The subscription shard reports 42 cases with one measured round each. It lacks the later explicit batch-execution proof field and cannot establish latency distributions or the full shared-versus-distinct pivot matrix. Separate hosted functional tests on the later `4049fdc` candidate verify actual batch execution, but do not supply these performance comparisons.

### A closer look at the 384-dimensional large rewrite

For the warm, serial case with 2,500 changed rows, the large-group algebraic requests recorded ten successful algebraic refreshes and ten `STATE_REJECTED` group-rescan rebases. The table gives medians within each observed outcome, in milliseconds. These are outcome-selected samples, not a randomized comparison.

| Recorded outcome | Samples | Total refresh | CDC stage | Delta generation | Delta execution | Candidate stage | Apply | Discarded attempt | Rebase |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Algebraic | 10 | 152.77 | 19.02 | 2.68 | 78.94 | 4.11 | 1.03 | 0.00 | — |
| Rebase after rejection | 10 | 334.71 | 18.87 | 2.71 | 78.24 | 2.14 | 0.00 | 110.02 | 38.41 |

The timing fields can overlap: the discarded-attempt timer spans work also represented by stage timers, and refresh time can include catch-up. Do not sum the columns. The skewed-group case had 20 `STATE_UNBOUND` pipeline outcomes after warmup, with a median refresh of 181.33 ms; its recorded decision fields do not include the staged candidate phases. The 40 large- and skewed-group samples discussed here all recorded zero catch-up time. Consequently these measured skewed rounds cannot establish the original rejection cost or a before/after speedup. Reproduce the initial rejection and its subsequent transitions with the corrected harness and candidate-bound paired measurements.

## Raw measurement checksums

SHA-256 hashes below identify the downloaded measurement JSON files; each artifact also contains its case logs and resource samples.

| Artifact suffix | Measurement SHA-256 |
|---|---|
| `centroid-cost-384` | `3d41ec22a0ae6405d2d7fb5d035575757aa3fe2c64720af8b9dead883f8d382f` |
| `centroid-cost-768` | `73e5046aae779d6fbca89e8ae933dd4a497b92183f5efaf9f7e126639b9b5950` |
| `centroid-cost-1536` | `00096e3b0cb1627d6c73b04d6f119d2e2bd4ccb498c09fca3bb5971afa8836d7` |
| `live-rag-10k-100k-384` | `44fea9acd0da7e17642b17105450265b48e87f9f3714e02b5c63aec067319382` |
| `live-rag-100k-768` | `1a7a2d0986d736c67829fff0b437493326f38ca75319348bef7897212fd37e3d` |
| `live-rag-100k-1536` | `efe053fccbeaa4268b3977e4f521dc660cc9bce6f37b514cb2ebd123c2ded8b1` |
| `subscription-scale-100k` | `fa90aa01b9c9693ac94e020c60f477ee7ab38cfe7bd4e8d0b133b2f08f51c1d8` |

# Issue 1671: exploratory centroid diagnostics

These results reproduce and inspect the 384-dimensional, 2,500-row rewrite
from [issue 1671](https://github.com/trickle-labs/pg-trickle/issues/1671).
They are not release qualification or a controlled paired comparison. The
historical and corrected benchmark runs were sequential on a shared Apple M1 Pro
host using linux/amd64 emulation; other work was active, and `EXPLAIN ANALYZE`
adds measurement overhead. The later drift correctness suites ran concurrently.

The historical image was `sha256:a8af34f4ac59af8073b1518458015e883f7eeeb1348b269f11bef8a395a9e825`,
associated with revision `16f18b438d57c1a579ac33bbea698249c6fc018f` in
[PR 1687](https://github.com/trickle-labs/pg-trickle/pull/1687), but not
independently source-certified here. The corrected exploratory image was
`sha256:6d5651452791014c37e2f3e298e58a16730e222844ae186080b8b782ba7e7603`.
Both used PostgreSQL 18.7, pgvector 1.0.0 and the same current diagnostic
harness. The corrected runtime came from the uncommitted combined candidate;
its tracked diff SHA-256 at the run was
`9ee705964f0ffdc9eee5ab00efb08c19b9dda82483410f37e273669f44659c70`.
That association is based on the local build record; the image is not
independently source-certified.

Each run used 5,000 source rows, three warmup rounds and 20 measured rounds per
group and requested strategy, yielding 240 observations. For the algebraic
request, the median refresh times and recorded strategies were:

| Group | Historical median | Corrected median | Executed strategy in each run |
| --- | ---: | ---: | --- |
| Small | 11,473 ms | 274 ms | 20 algebraic |
| Medium | 11,525 ms | 181 ms | 18 algebraic, 2 rebase rescans |
| Large | 11,602 ms | 304 ms | 10 algebraic, 10 rebase rescans |
| Skewed | 159 ms | 210 ms | 20 pipeline fallbacks |

These figures are observations, not speedup or regression estimates. In
particular, the skewed median was higher in the corrected run, but the shared
host and sequential order cannot establish whether that difference persists.
The skewed measured rounds were already unbound after warmup, so they must not
be described as algebraic execution.

Separate single-refresh plan traces reproduced the original decision path.
The historical plan estimated three rows for a 5,000-row staged input and used
a nested loop that scanned that input 2,500 times. The corrected trace estimated
5,000 rows and used hash joins. Both recorded `STATE_REJECTED` / `ChangeLimit`
and a bound rebase. This supports the staged-input statistics explanation for
the historical hotspot; it does not quantify a qualified improvement.

A later single-refresh trace used the verified `4049fdc370292fb51919ddfeec70d0b117ca28e4`
candidate package with pgvector 0.8.7. Its staged scan estimated and returned
5,000 rows in one loop under a hash join. The refresh again recorded
`STATE_REJECTED` / `ChangeLimit` and a bound group-rescan rebase. This is
candidate-bound structural evidence, not a paired timing measurement; the
historical image remains uncertified. The [candidate evidence bundle](../../../EVIDENCE_ARCHIVE.md)
has SHA-256 `12d8d27388ddd2787ad5c2f87033118a084d3168faf32f504000fb0632c52df7`.
It contains the SQL, raw plan logs, package provenance and the separate
2,000-refresh drift logs and installation observations. All five selected
drift cases passed on each supported pgvector version; this is correctness
evidence for `4049fdc`, not qualification of the eventual accepted candidate.
The bundle does not contain the candidate package bytes or image-verification
output. Its manifest and installation observations alone cannot independently
reverify source and image binding; the package came from
[hosted run 49345335493](https://github.com/trickle-labs/pg-trickle/actions/runs/49345335493).

The [raw evidence bundle](../../../EVIDENCE_ARCHIVE.md) has SHA-256
`9c5b08998db5fc5619c8b832892394be651e8df78cfa6d6a0296ba40acc2a06d`.
It contains the logs, reports, resource samples, plan traces and per-file
hashes from:

- `artifacts/issue-1671-original-rewrite-baseline/`
- `artifacts/issue-1671-history-rewrite2500-100/`
- `artifacts/issue-1671-original-plan/`
- `artifacts/issue-1671-corrected-plan/`

The controlled paired centroid and RAG matrices, subscription scaling study,
allocation/copy measurements, regression disposition, S1 release gate and
final accepted-candidate package qualification remain outstanding. Use fresh,
isolated workspaces for each attempt and retain first-attempt failures.

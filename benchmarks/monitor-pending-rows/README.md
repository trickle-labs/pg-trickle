# `change_buffer_sizes()` exact-count probe

This probe measures the installed `pgtrickle.change_buffer_sizes()` call against
two images on the same local Docker host. It keeps every `pgbench` latency row
and the large-buffer plans so the exact-count cost can be reviewed.

Build the baseline image from `f437d76dc7d88d138dc7aa374224337092db7961`
and the candidate image from the task revision, then run:

```sh
PGS_E2E_PLATFORM=linux/amd64 DOCKER_DEFAULT_PLATFORM=linux/amd64 \
BASELINE_IMAGE=pg_trickle_e2e:prod-reliability-f437d76-pg18.7 \
CANDIDATE_IMAGE=pg_trickle_e2e:prod-reliability-monitor-20261229a \
bash benchmarks/monitor-pending-rows/run.sh
```

The script starts one disposable PostgreSQL container at a time and removes it
after each image. The first case has one shared source buffer and two consumers
with ten unconsumed change records each. The second retains 50,010 physical CDC
records for a slow consumer while the fast consumer has only ten records past
its frontier. Each case has three 50-transaction warmups and three measured
trials of 300 transactions, one client and one worker. The summary uses nearest
rank p50/p95 over all 900 measured transactions per image and case. Raw samples
are retained in the result archive.

## 2026-12-29 result

Both containers ran PostgreSQL 18.7 on linux/amd64 images under Docker Desktop
on the same Apple ARM host (Docker Desktop assigned 10 CPUs and 16 GiB). This is
a paired, synthetic local comparison; the emulated image platform and synthetic
buffers do not establish production hardware latency.

| Case | Baseline p50 / p95 | Candidate p50 / p95 |
|---|---:|---:|
| Small, 10 pending records per consumer | 2.153 / 2.778 ms | 1.737 / 3.308 ms |
| Large, 50,010 pending records for slow consumer | 2.179 / 2.768 ms | 7.021 / 8.690 ms |

The small case is within measurement noise. The large case adds roughly 4.8 ms
at p50 and 5.9 ms at p95 over the old statistics lookup, which returned retained
buffer size rather than consumer-pending rows. This is the cost of making that
diagnostic exact at this tested scale. It is not evidence that the old and new
results are semantically equivalent.

The candidate `EXPLAIN (ANALYZE, BUFFERS)` used each consumer's literal stored
frontier LSN. For the fast consumer's ten-row tail, PostgreSQL used an
`Index Only Scan` on `idx_changes_<stable-name>_lsn_pk_cid` (four shared hit
blocks). For the lagging consumer, whose frontier predates almost every row,
PostgreSQL chose a sequential scan (569 shared hit blocks). That plan reads the
buffer because almost every retained record contributes to the exact count.

The baseline image was `sha256:4c7c2f2a78e699cc60bd25d874b4b596d710ad80e4989a47a019a4eef143fcbd`,
with extension `.so` SHA-256 `b4a3845976e9e978ff12451106c9f7e5f9be136a9c6c32f6a16d6e17be477cd8`.
The candidate image was `sha256:8da87fe5aedc9033f002262459a234e64e43cb2fde443b3b06d6e945a731ce42`,
with extension `.so` SHA-256 `e17491fac5632601b63d7b2e085f755e80a570c3c4e643c62431fd42693c58be`.
The candidate source file `src/monitor/mod.rs` had SHA-256
`48456a36001e064f30f04db5e54d1017abc4e71af93400abab25f250ef3f79fa`; the
baseline source file at the examined commit had SHA-256
`9e2b0a3b316afaccf08f094ccea1bc0e5f57a22ad4e01a33c3a7fe42a9147459`.

`results/2026-12-29/` contains the summary, exact plans, image/version metadata,
and a compressed archive of raw samples plus both initial attempts. The first
attempt's summarizer expected an older five-column pgbench log; its raw samples
were retained, then parsed after correcting the PostgreSQL 18 six-column
format. The second attempt corrected the plan to bind each frontier value and
is the result reported above.

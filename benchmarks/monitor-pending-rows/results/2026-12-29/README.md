# Paired sample record

- Baseline examined revision: `f437d76dc7d88d138dc7aa374224337092db7961`.
- Candidate worktree: same base plus the monitor implementation whose source hash is recorded in the parent benchmark README.
- PostgreSQL: 18.7 (`Debian 18.7-1.pgdg12+2`).
- Platform: linux/amd64 images on one Docker Desktop aarch64 host, 10 assigned CPUs, 16 GiB assigned memory.
- Each summary cell pools three raw runs of 300 transactions after a separate 50-transaction warmup per run; one client, one worker, no rate limit.
- `candidate-explain-large.txt` records the concrete frontier-LSN plans for the fast and lagging consumers.
- `raw-and-first-attempts.tar.gz` contains all transaction logs, run summaries, setup logs, image IDs, preliminary scalar-subquery plan and the corrected concrete-frontier plan.

Raw archive SHA-256: `e79f5ed00dd33f257c502773b016ddd4d9de0f1707faac094984ea71baeab65f`.

The first command run completed both benchmark arms, but its summarizer rejected the PostgreSQL 18 six-column pgbench rows. Those raw samples were preserved and subsequently summarized by the corrected parser. The first arm's `EXPLAIN` used a scalar frontier subquery and is superseded by the second arm's plan using the actual stored frontier literal.

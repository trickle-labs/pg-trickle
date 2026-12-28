# Clean-install quickstart smoke result

The documented `playground/` quickstart was run with an isolated Compose project:

```sh
docker compose -p pgt-prod-reliability -f playground/docker-compose.yml up -d
```

The pulled `ghcr.io/trickle-labs/pg_trickle:latest` image was
`sha256:3c70a471db865079630ef6a7573a18746d2abaa802b1452566203cca881e545d`.
It reported pg_trickle `0.110.0` and PostgreSQL 18.6. After applying the
README's insert and manual `sales_by_region` refresh exercise, the background
refresh for `top_products` failed with `column d2.product_name does not exist`.
Its catalog status remained `ERROR` with eight stale rows. The first failure
output is preserved in [`quickstart/first-failure.log`](quickstart/first-failure.log).

The exact seed and insert were then run on the source-built candidate image
`pg_trickle_e2e:prod-reliability-f617e50` (`sha256:a468c5088f32056b71393d90205544d934f3ca7b0f7c92a94af053498c057fe2`,
PostgreSQL 18.7, built from
`f617e50c31943453a1aa86ec412f2cf4a37de306`). Its background scheduler kept
`top_products` `ACTIVE`, logged a `DIFFERENTIAL` refresh (`+4 -0`), and matched
the native query with `EXCEPT ALL` in both directions (`0 missing`, `0 extra`).
The trusted baseline image from `c7a1204945196d6c045fe6d9ce889c61f0819753`
also passed a manual differential refresh and the symmetric comparison.

The new light-E2E regression additionally passed against stock PostgreSQL 18.6
using an extension package verified for PR head `09d81ae62ff2c7284cee9021b9e1a61d8373e970`.
It includes an inserted order and a product-name update, comparing each
maintained result with its native query.

A full-harness scheduler regression now covers the same grouped join/window
query after both mutations. It passed against the source-built PostgreSQL 18.7
image, requiring a new `SCHEDULER`-initiated, completed `DIFFERENTIAL` history
row with no full fallback and exact native parity each time.

Replay the full-harness scheduler case with:

```sh
PATH=/private/tmp/pgtrickle-python312:$PATH \
PGS_E2E_IMAGE=pg_trickle_e2e:prod-reliability-f617e50 \
bash scripts/run_e2e_tests.sh --test e2e_bgworker_tests \
  test_scheduler_grouped_join_window_refreshes_differential \
  --retries 0 --no-fail-fast
```

The deployed `latest` image failure remains unresolved in that published image;
no release image was changed or published during this task. Current source
behavior passed on both PostgreSQL 18.6 and 18.7, so this task adds regression
coverage but does not claim a fix for the already-published image.

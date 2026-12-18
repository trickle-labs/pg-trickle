# Measurement note

This attempt began with the earlier resource sampler, which scanned source,
silver, and retained CDC rows to compute exact maxima, counts, and row bytes.
That added unbalanced read I/O to shadow measurements. At 2026-12-07 01:48 UTC,
the live sampler functions were replaced with catalog-based heap/relation
sizes, `pg_class.reltuples` row estimates, source progress from
`pg_stat_activity`, and silver freshness from the catalog frontier timestamp.

At 2026-12-07 01:52 UTC, the row estimate was changed again to
`pg_stat_all_tables.n_live_tup` after observing that `reltuples` did not move
with ongoing inserts. This remains an estimate; relation-size bytes are exact.

Samples before and after that change use different methods. Keep this attempt
in availability denominators, but do not use its latency, throughput, or
freshness series as the locked-versus-shadow comparison. The next clean paired
run uses the corrected sampler throughout.

# Abort diagnosis

The insert/locked arm was intentionally cancelled after a scheduler stall was
confirmed. The runner summary records the attempt as `ABORTED`; no shadow arm
started.

- 25M rows, seed 1561, PostgreSQL 18.7, default strategy `locked`.
- At `2026-12-07 20:31:42.366 UTC`, scheduler PID 67 waited for
  `AccessShareLock` on OID 17878 (`silver_1.umsatzstatistik`), held by PID 289
  running `pgtrickle.refresh_stream_table('silver_1.umsatzstatistik')`.
- The server log context is the `load_shed_buffer_guard_ids()` query in
  `src/scheduler/mod.rs`, specifically its `pg_total_relation_size(cb.oid)`
  predicate. PostgreSQL evaluated the size call against the locked silver
  relation before restricting the catalog scan to the change-buffer schema.
- The unrelated stream had 214 completed refreshes at the last successful
  job; that count remained unchanged while the scheduler was waiting. Source
  writes and silver readers also queued behind the expected locked FULL.
- The paired run was stopped after more than six minutes of this wait to avoid
  measuring a known failed arm for the full refresh duration. This attempt is
  retained in the availability denominator.

Raw lock and server-log evidence is in this directory. The root summary is
`summary.json` and records the arm as `ABORTED`.

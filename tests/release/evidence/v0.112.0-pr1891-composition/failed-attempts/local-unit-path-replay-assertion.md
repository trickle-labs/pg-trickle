# Local formatter assertion first attempt

Command: `just test-unit`, run after the exporter switched from a quoted SQL
literal to collision-safe dollar quoting.

Result: 2,872 passed and one failed. The formatter output correctly contained
`set_config('search_path', $pgt_path$public$pgt_path$, true)`, while the unit
assertion still expected the prior single-quoted form. This was a stale test
expectation, not a runtime or replay failure.

Disposition: updated the assertion to check the dollar-quoted output. The
subsequent host run passed all 2,873 unit tests.

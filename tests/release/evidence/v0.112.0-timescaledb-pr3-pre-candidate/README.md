# PR 3 pre-candidate performance reproduction

This report is an investigation sample on current main, not final PR 3 or
v0.112.0 release qualification.

- Source/test revision: `b2b49a29a39ac6138f83a80499dd73f3bbc9b2ae`
- Runtime package payload SHA-256: `e6259dca46fc2d22b35d66783f26b272542e892488068c6499842adcc1303f2d`
- PostgreSQL / TimescaleDB: 18.7 / 2.32.3
- Runner: Linux arm64, Docker on Darwin arm64
- Base image: `timescale/timescaledb-ha:pg18.7-ts2.32.3@sha256:cc6bd9c12357c7434219f0be607d7731fe19a68e529d1d97ac58077505ab1067`
- Platform image digest: `sha256:6707b596c7c1f8cd3bb8fad1871ba8234967b26fce9754ba1827bb05c03f403d`
- Result: 23/23 selected cases passed, zero skipped, zero retries

The adjacent JSON is the unrounded raw performance-smoke record, including
individual refresh durations, strategy counts, frontiers and buffer counts.
The runner command selected the 23 cases in the compatibility matrix before
the restore case was added. This sample does not include the new restore test.

No repeated paired baseline run or causal attribution was produced from this
sample. See the compatibility document's PR 2 overhead reproduction section
for its comparison and limits.

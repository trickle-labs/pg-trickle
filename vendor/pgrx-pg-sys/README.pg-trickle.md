# pg_trickle pgrx-pg-sys backport

This directory starts from the published `pgrx-pg-sys` 0.18.0 crate
(upstream revision `0486b47e9280127c8f7426ba1e1de260450dfd32`). It carries
the PostgreSQL error propagation fixes from pgrx PRs #2361 and #2458:

- `cb6f9dae4b00465c8b658f869e8c04645d47e73b` (#2361).
- The error-path changes from `786030b603ccfec23e47ef5c663113eb23d908da`
  through `2a7eef9b0726d6d6886b235c4a7ae38a45c9e595` (#2458).

One match arm is placed into the 0.18 `pgrx_extern_c_guard` context, which
differs from the upstream base. Keep the upstream MIT license alongside this
copy. Remove the backport when a fully qualified upstream dependency supports
the project's PostgreSQL minor-version and package compatibility contract.

Caught PostgreSQL errors now remain on PostgreSQL's error stack until handled.
Worker recovery boundaries use `PgTryBuilder` to clear handled errors; raw
`catch_unwind` must not silently consume them.

The pgrx 0.20.1 migration in #1517 was also evaluated. It restores error
metadata, but its PostgreSQL 18.7-generated bindings referenced a symbol absent
from 18.6 in the experimental package; building against 18.6 avoids that
load failure but omits an upstream 18.7 composite-datum protection. That
migration needs separate minor-version and release qualification. A hook-only
shim was not selected because it would leave other pgrx FFI boundaries and
error recovery paths unchanged.

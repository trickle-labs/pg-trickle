-- pg_trickle 0.109.0 -> 0.110.0 upgrade migration
--
-- Issue #1763: Replace legacy unsafe covering row-identity indexes left behind
-- by upgrades from v0.108.3 (and earlier) with the bounded layout introduced in
-- PR #1390, without altering key expressions, uniqueness semantics, replica
-- identity assignments, frontiers, CDC state, or stream-table contents.

CREATE OR REPLACE FUNCTION pgtrickle."rebuild_row_id_indexes"() RETURNS TEXT /* String */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'rebuild_row_id_indexes_wrapper';

REVOKE EXECUTE ON FUNCTION pgtrickle.rebuild_row_id_indexes() FROM PUBLIC;

SELECT pgtrickle.rebuild_row_id_indexes();

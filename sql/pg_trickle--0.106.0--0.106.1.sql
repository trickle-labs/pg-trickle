-- v0.109.0 package guard. The original migration is archived under sql/archive/migrations/.
DO $$
BEGIN
    RAISE EXCEPTION 'pg_trickle 0.106.0 cannot be upgraded directly to 0.109.0: the minimum supported source is 0.106.1'
        USING HINT = 'See docs/UPGRADING.md for verified intermediate upgrades or backup, export and recreation.';
END
$$;

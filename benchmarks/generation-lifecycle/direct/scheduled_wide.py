"""Bounded native scheduler qualification for the wide generation fixture."""

import shutil
import signal
import sys
import time

if not __debug__:
    raise RuntimeError("qualification requires Python assertions")
mode = sys.argv[1:]
sys.argv = [sys.argv[0], "wide"]
import experiment as e
from fixture import QUERY, SETUP

import scheduled as s


def timeout(_signum, _frame):
    raise TimeoutError("wide scheduler attempt exceeded 1200 seconds")


def setup(c, rows=20000):
    assert rows in (200, 20000)
    source = SETUP.replace(
        "generate_series(1, 10000)", f"generate_series(1, {rows // 2})"
    ).replace(
        "generate_series(10001, 20000)", f"generate_series(10001, {10000 + rows // 2})"
    )
    s.enable(c, False)
    statements = [sql.strip() for sql in source.split(";") if sql.strip()]
    for sql in statements:
        if sql.startswith("CREATE TABLE"):
            c.execute(sql)
    c.execute(
        "CREATE SCHEMA ga; CREATE SCHEMA gb; CREATE TABLE gb.slots(g int, charge bigint)"
    )
    s.create_scheduled(c, "ga.engine", QUERY, "AUTO")
    s.set_paused(c, True, "ga.engine")
    fields = e.one(
        c,
        """SELECT string_agg(quote_ident(attname),',' ORDER BY attnum)
      FROM pg_attribute WHERE attrelid='ga.engine'::regclass AND attnum>0
      AND NOT attisdropped AND attname NOT LIKE '__pgt_%'""",
    )
    assert len(fields.split(",")) == 61
    c.execute(f"""
      CREATE TABLE ga.slots(g int PRIMARY KEY,charge bigint,leaf oid,marker oid,
        build_id bigint,request_id bigint,job_id bigint,vacuum_nudged_at timestamptz);
      CREATE TABLE ga.root(singleton bool PRIMARY KEY CHECK(singleton),g int REFERENCES ga.slots);
      CREATE TABLE ga.generations(g int NOT NULL,LIKE ga.engine) PARTITION BY LIST(g);
      CREATE TABLE ga.direct_metrics(g bigint PRIMARY KEY,pointer_us bigint);
      CREATE TABLE ga.w0 AS SELECT 1;
      INSERT INTO ga.slots(g,charge,leaf,marker) VALUES(0,0,'ga.engine'::regclass,'ga.w0'::regclass);
      INSERT INTO ga.root VALUES(true,0);
      CREATE VIEW ga.direct_visible AS SELECT __pgt_row_id,{fields},tableoid AS origin_oid,ctid AS origin_tid
        FROM ga.engine WHERE (SELECT g FROM ga.root)=0 UNION ALL
        SELECT __pgt_row_id,{fields},tableoid,ctid FROM ga.generations WHERE g=(SELECT g FROM ga.root);
      CREATE FUNCTION ga.selected() RETURNS int LANGUAGE plpgsql STABLE SECURITY DEFINER
        SET search_path=pg_catalog,pg_temp AS $$ DECLARE selected int; BEGIN
          SELECT r.g INTO STRICT selected FROM ga.root r JOIN ga.slots s USING(g)
            JOIN pg_catalog.pg_inherits i ON i.inhrelid=s.leaf
            WHERE r.singleton AND s.charge=0 AND i.inhparent='ga.generations'::regclass;
          RETURN selected; END $$;
      CREATE VIEW ga.source WITH (security_barrier=true) AS
        SELECT __pgt_row_id,{fields} FROM ga.generations WHERE g=(SELECT ga.selected());
      CREATE TABLE ga.requests(id bigint PRIMARY KEY,build_id bigint UNIQUE,job_id bigint UNIQUE,
        published_generation bigint UNIQUE,
        CHECK ((build_id IS NULL AND job_id IS NULL AND published_generation IS NULL)
          OR (build_id IS NOT NULL AND job_id IS NOT NULL AND published_generation IS NOT NULL)));
      CREATE TABLE ga.intent(singleton boolean PRIMARY KEY CHECK(singleton),
        request bigint NOT NULL REFERENCES ga.requests(id), anchor oid NOT NULL,
        root int NOT NULL REFERENCES ga.slots(g), charge bigint NOT NULL CHECK(charge>0),
        build bigint NOT NULL UNIQUE);
      CREATE TABLE ga.binding AS SELECT c.oid AS view_oid,p.oid AS selector_oid,c.relowner AS owner_oid,
        md5(w.ev_action::text) AS rule,md5(pg_get_functiondef(p.oid)) AS body
        FROM pg_class c JOIN pg_rewrite w ON w.ev_class=c.oid CROSS JOIN pg_proc p
        WHERE c.oid='ga.source'::regclass AND w.rulename='_RETURN'
          AND p.oid='ga.selected()'::regprocedure;
      CREATE TABLE ordinary_src(id int PRIMARY KEY,amount int); INSERT INTO ordinary_src VALUES(1,10);
    """)
    s.create_scheduled(
        c, "public.ordinary", "SELECT * FROM ordinary_src", "DIFFERENTIAL"
    )
    for sql in statements:
        if not sql.startswith("CREATE TABLE"):
            c.execute(sql)
    assert (
        e.one(
            c,
            "SELECT (SELECT count(*) FROM stable_source_a)+(SELECT count(*) FROM stable_source_b)",
        )
        == rows
    )


def container(path="direct", plans=False):
    assert path in ("direct", "shadow")
    assert shutil.disk_usage(".").free > 7.5 * 1024**3
    signal.signal(signal.SIGALRM, timeout)
    signal.alarm(1200)
    e.IMAGE = "pg_trickle_e2e:generation-repair-1739"
    return (
        e.box_for_run()
        .with_kwargs(mem_limit="3g", nano_cpus=4_000_000_000)
        .with_command(
            "postgres -c pg_trickle.change_buffer_durability=logged "
            "-c pg_trickle.scheduler_interval_ms=100 -c pg_trickle.min_schedule_seconds=1 "
            "-c pg_trickle.parallel_refresh_mode=on -c pg_trickle.max_parallel_workers=2 "
            "-c pg_trickle.shadow_max_concurrent_builds=2 -c autovacuum_naptime=1s "
            "-c autovacuum_max_workers=4 -c max_worker_processes=16 "
            "-c log_lock_waits=on -c deadlock_timeout=1ms -c temp_file_limit=1GB "
            f"-c bench.path={path} "
            + (
                "-c shared_preload_libraries=pg_trickle,auto_explain -c auto_explain.log_min_duration=10ms "
                "-c auto_explain.log_analyze=on -c auto_explain.log_buffers=on -c auto_explain.log_wal=on "
                "-c auto_explain.log_nested_statements=on -c auto_explain.log_format=json"
                if plans
                else ""
            )
        )
    )


def quiet(c):
    start = time.monotonic()
    since = None
    while since is None or time.monotonic() - since < 5:
        assert time.monotonic() - start < 240
        active = e.one(
            c,
            "SELECT count(*) FROM pg_stat_activity WHERE backend_type='autovacuum worker' AND datname=current_database()",
        )
        since = None if active else since or time.monotonic()
        time.sleep(0.1)
    e.log(quiet_ms=e.ms(start))


def builds(c):
    return c.execute("""SELECT build_id,state,worker_pid,helper_pid,snapshot_queue_ms,snapshot_hold_ms,
      bulk_build_ms,index_build_ms,catchup_rounds,last_catchup_rows,catchup_total_ms,
      diff_stage_ms,cutover_queue_ms,cutover_hold_ms,cutover_commit_ms,error_detail
      FROM pgtrickle.pgt_shadow_builds ORDER BY 1""").fetchall()


def complete(c, ticket):
    def done():
        assert all(row[1] not in ("FAILED", "ABORTED") for row in builds(c)), builds(c)
        return s.receipt(c, "ga", ticket)[0]

    e.wait(done)
    result = s.complete(c, "ga", ticket)
    indexes = c.execute("""SELECT pg_get_indexdef(indexrelid) FROM pg_index
        WHERE indrelid=(SELECT leaf FROM ga.slots JOIN ga.root USING(g)) AND indisvalid ORDER BY 1""").fetchall()
    assert len(indexes) == 5 and all(
        any(k in row[0] for row in indexes)
        for k in (
            "row_probe_v1",
            "satz_id",
            "fa_nr_src, erst_ae_dat",
            "kto_nr, satz_art",
            "ingested_at",
        )
    ), indexes
    assert s.history_count(c, "ga", "FULL") == ticket
    return result


GOLD = "SELECT fa_nr_src,count(*) AS n,sum(ges_wert) AS total FROM ga.source GROUP BY fa_nr_src"
SILVER = "SELECT satz_id,ges_wert,payload_001 FROM ga.source"


def main():
    from resources import measured

    assert mode in ([], ["insert"], ["focused"])
    with measured("operational", plans=True) as (box, c, _):
        assert e.one(c, "SHOW pg_trickle.full_refresh_strategy") == "locked"
        initial = e.wal(c)
        setup(c)
        c.execute("VACUUM (ANALYZE)")
        quiet(c)
        import lifecycle as life

        heads = life.source_heads(c)
        s.enqueue(c, "ga", 1)
        s.set_paused(c, False, "ga.engine")
        start = e.now()
        s.enable(c, True)
        complete(c, 1)
        e.log(
            bootstrap_ms=e.ms(start),
            builds=builds(c),
            heads=heads,
            frontier=e.checkpoint(c, "engine"),
            db=e.size(c),
        )
        for name, query in [("silver", SILVER), ("gold", GOLD)]:
            s.create_scheduled(c, "public." + name, query, "DIFFERENTIAL")
            e.log(name=name, frontier=e.checkpoint(c, name))
        if mode == ["insert"]:
            from wide_pressure import pressure as campaign
        elif mode == ["focused"]:
            from wide_cycles import focused as campaign
        else:
            from wide_load import campaign
        campaign(box, c, heads, initial)


if __name__ == "__main__":
    main()

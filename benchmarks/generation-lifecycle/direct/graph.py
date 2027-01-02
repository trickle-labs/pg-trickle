"""Graph conformance against the isolated, installed generation read overlay."""

import json
import sys
from concurrent.futures import ThreadPoolExecutor

import psycopg
import run as direct

import experiment as e
from recovery_probe import checkpoint, inventory

SCHEMAS = ("ga", "gb")
COLUMNS = "id,grp,amount,payload"
PARENTS = {
    s: f"SELECT {COLUMNS} FROM {s}.a UNION ALL SELECT {COLUMNS} FROM {s}.b"
    for s in SCHEMAS
}
CHILDREN = {
    "joined": "SELECT l.id,l.grp,l.amount AS left_amount,r.amount AS right_amount FROM ga.source l JOIN gb.source r ON l.id=r.id",
    "grouped": "SELECT grp,count(*) AS n,min(amount) AS lo,sum(amount) AS total FROM ga.source GROUP BY grp",
    "unique_payloads": "SELECT DISTINCT grp,payload FROM ga.source",
    "combined": "SELECT grp,payload FROM ga.source UNION ALL SELECT grp,payload FROM gb.source",
}


def create(c, name, sql, mode):
    c.execute(
        "SELECT pgtrickle.create_stream_table(%s,%s,'1h',%s,cdc_mode=>'TRIGGER')",
        (name, sql, mode),
    )


def setup(c):
    assert e.one(c, "SHOW pg_trickle.full_refresh_strategy") == "locked"
    c.execute(
        "CREATE ROLE graph_owner; GRANT CREATE ON SCHEMA public TO graph_owner; GRANT USAGE ON SCHEMA pgtrickle TO graph_owner"
    )
    signature = e.one(
        c,
        """SELECT oid::regprocedure::text FROM pg_proc
     WHERE pronamespace='pgtrickle'::regnamespace AND proname='create_stream_table'
       AND 'cdc_mode'=ANY(proargnames)""",
    )
    assert signature.startswith("pgtrickle.create_stream_table(")
    c.execute(f"GRANT EXECUTE ON FUNCTION {signature} TO graph_owner")
    for schema, query in PARENTS.items():
        c.execute(f"""CREATE SCHEMA {schema};
            CREATE TABLE {schema}.a(id int PRIMARY KEY, grp int NOT NULL, amount int NOT NULL, payload text NOT NULL);
            CREATE TABLE {schema}.b(LIKE {schema}.a INCLUDING ALL);""")
        create(c, f"{schema}.engine", query, "AUTO")
        c.execute("SELECT pgtrickle.pause_scheduler(ARRAY[%s])", (f"{schema}.engine",))
        c.execute(f"""CREATE TABLE {schema}.slots(g int PRIMARY KEY, charge bigint, leaf oid, marker oid);
        CREATE TABLE {schema}.root(singleton bool PRIMARY KEY CHECK(singleton),g int REFERENCES {schema}.slots);
        CREATE TABLE {schema}.generations(g int NOT NULL,LIKE {schema}.engine) PARTITION BY LIST(g);
        CREATE TABLE {schema}.direct_metrics(g bigint PRIMARY KEY,pointer_us bigint);
        CREATE TABLE {schema}.w0 AS SELECT 1;
        INSERT INTO {schema}.slots VALUES(0,0,'{schema}.engine'::regclass,'{schema}.w0'::regclass);
        INSERT INTO {schema}.root VALUES(true,0);
        CREATE VIEW {schema}.direct_visible AS
           SELECT __pgt_row_id,{COLUMNS},tableoid AS origin_oid,ctid AS origin_tid FROM {schema}.engine
             WHERE (SELECT g FROM {schema}.root)=0
           UNION ALL
           SELECT __pgt_row_id,{COLUMNS},tableoid,ctid FROM {schema}.generations
             WHERE g=(SELECT g FROM {schema}.root);
        CREATE FUNCTION {schema}.selected() RETURNS int LANGUAGE plpgsql STABLE
          SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
        DECLARE selected int;
        BEGIN
          SELECT r.g INTO STRICT selected FROM {schema}.root r JOIN {schema}.slots s USING(g)
          JOIN pg_catalog.pg_inherits i ON i.inhrelid=s.leaf
          WHERE r.singleton AND s.charge=0 AND i.inhparent='{schema}.generations'::regclass;
          RETURN selected;
        END $$;
        REVOKE ALL ON FUNCTION {schema}.selected() FROM PUBLIC;
        CREATE VIEW {schema}.source WITH (security_barrier=true) AS
          SELECT __pgt_row_id,{COLUMNS} FROM {schema}.generations WHERE g=(SELECT {schema}.selected());
        GRANT USAGE ON SCHEMA {schema} TO graph_owner;
        GRANT SELECT ON {schema}.source TO graph_owner;
        GRANT EXECUTE ON FUNCTION {schema}.selected() TO graph_owner;
        INSERT INTO {schema}.a SELECT n,n%3,n*10,'p'||(n%3) FROM generate_series(1,12) n;
        INSERT INTO {schema}.b SELECT n,n%3,n*10,'p'||(n%3) FROM generate_series(13,20) n;
        """)
    e.log(
        pg=e.one(c, "SELECT version()"),
        n=20,
        locked=e.one(c, "SHOW pg_trickle.full_refresh_strategy"),
    )


def state(c, schema, name):
    return c.execute(
        f"""SELECT frontier::text,(SELECT max(refresh_id) FROM {e.HISTORY} h
         WHERE h.pgt_id=s.pgt_id AND status='COMPLETED') FROM {e.ENGINE} s
         WHERE pgt_schema=%s AND pgt_name=%s""",
        (schema, name),
    ).fetchone()


def refresh(c, schema, name):
    prior = state(c, schema, name)
    wal = e.wal(c)
    started = e.now()
    with c.transaction():
        c.execute("SET LOCAL pg_trickle.refresh_strategy='differential'")
        c.execute("SELECT pgtrickle.refresh_stream_table(%s)", (f"{schema}.{name}",))
    elapsed = e.ms(started)
    result = state(c, schema, name)
    action = c.execute(
        f"SELECT action,was_full_fallback FROM {e.HISTORY} WHERE refresh_id=%s",
        (result[1],),
    ).fetchone()
    assert (
        action == ("DIFFERENTIAL", False)
        and prior[0] != result[0]
        and prior[1] != result[1]
    ), (name, prior, result, action)
    e.log(diff=f"{schema}.{name}", ms=elapsed, wal_bytes=e.wal(c) - wal)
    if name == "engine" and schema in SCHEMAS:
        e.equal(c, PARENTS[schema], f"SELECT {COLUMNS} FROM {schema}.source")
    return result


def publish(
    box,
    c,
    schema,
    writer=lambda _: None,
    retain=lambda: None,
    during_commit=lambda: None,
):
    parent_id = e.one(
        c,
        f"SELECT pgt_id FROM {e.ENGINE} WHERE pgt_schema='{schema}' AND pgt_name='engine'",
    )
    g = e.one(
        c,
        f"SELECT coalesce(max(generation),0)+1 FROM {direct.BUILDS} WHERE pgt_id={parent_id}",
    )
    assert e.one(c, f"SELECT count(*) FROM {schema}.slots WHERE g>0") < 2
    checkpoint(c)
    assert not inventory(c, "graph_admission") and e.size(c) + e.RESERVE < e.CAP
    started = e.now()
    wal = e.wal(c)
    c.execute(f"""CREATE TABLE {schema}.w{g} AS SELECT 1;
      INSERT INTO {schema}.slots VALUES({g},{e.RESERVE},NULL,'{schema}.w{g}'::regclass);""")
    direct.lock(c, 103)
    direct.lock(c, 104)
    direct.lock(c, 107)
    build = e.one(c, f"SELECT pgtrickle.start_shadow_full_refresh('{schema}.engine')")
    name = f"{schema}.__pgt_shadow_{parent_id}_{g}"
    c.execute(f"UPDATE {schema}.slots SET leaf='{name}'::regclass WHERE g={g}")
    direct.waiting(c, 103)
    with e.connect(box) as w:
        writer_started = e.now()
        writer(w)
        writer_ms = e.ms(writer_started)
    direct.release(c, 103)
    direct.waiting(c, 104)
    for index in (
        "pgtrickle.row_probe_v1(__pgt_row_id)",
        "id",
        "grp",
        "amount",
        "payload",
    ):
        c.execute(f"CREATE INDEX CONCURRENTLY ON {name} ({index})")
    c.execute(
        f"ALTER TABLE {name} ADD COLUMN g int DEFAULT {g} NOT NULL, ADD CHECK(g={g})"
    )
    retain()
    direct.release(c, 104)
    direct.waiting(c, 107)
    during_commit()
    direct.release(c, 107)

    def ready():
        result, detail = c.execute(
            f"SELECT state,error_detail FROM {direct.BUILDS} WHERE build_id={build}"
        ).fetchone()
        assert result not in ("FAILED", "ABORTED"), detail
        return result == "COMPLETED"

    e.wait(ready)
    assert e.one(c, f"SELECT g FROM {schema}.root") == g
    assert e.one(c, f"SELECT count(*) FROM {schema}.engine") == 0
    e.equal(c, PARENTS[schema], f"SELECT {COLUMNS} FROM {schema}.source")
    e.log(
        full=schema,
        generation=g,
        writer_callback_ms=writer_ms,
        ms=e.ms(started),
        wal_bytes=e.wal(c) - wal,
        db_bytes=e.size(c),
    )
    return g, name


def output(c, name):
    cols = e.one(
        c,
        f"""SELECT string_agg(quote_ident(attname),',' ORDER BY attnum)
        FROM pg_attribute WHERE attrelid='public.{name}'::regclass AND attnum>0
        AND NOT attisdropped AND NOT starts_with(attname,'__pgt_')""",
    )
    return f"SELECT {cols} FROM public.{name}"


def compare_children(c, skip=()):
    for name, sql in CHILDREN.items():
        if name not in skip:
            e.equal(c, sql, output(c, name))


def mutate(c, schema, n):
    with c.transaction():
        c.execute(f"DELETE FROM {schema}.a WHERE id={n}")
        c.execute(f"UPDATE {schema}.a SET id={30 + n},amount=amount+7 WHERE id={n + 1}")
        c.execute(f"INSERT INTO {schema}.a VALUES({40 + n},1,-{n},'p1')")
        c.execute(
            f"UPDATE {schema}.b SET grp=1,amount=amount+11,payload='unique-{n}' WHERE id=13"
        )


def fault(c, name, stmt, expected):
    original = state(c, "public", name)
    rows = f"SELECT record_send(s) FROM (SELECT * FROM {name}) s ORDER BY 1"
    images = c.execute(rows).fetchall()
    try:
        with c.transaction():
            c.execute(stmt)
            c.execute("SELECT pgtrickle.refresh_stream_table(%s)", (name,))
    except psycopg.Error as error:
        assert expected in str(error), str(error)
    else:
        raise AssertionError("fault advanced a child")
    assert state(c, "public", name) == original
    assert c.execute(rows).fetchall() == images
    e.log(rollback_checked=name, rejection=expected)


def admissions(c):
    c.execute("SET ROLE graph_owner")
    try:
        for query in (
            "SELECT id FROM ga.engine",
            "SELECT a.id,b.id AS other_id FROM ga.source a LEFT JOIN gb.source b ON a.id=b.id",
            "SELECT id FROM ga.source LIMIT 1",
        ):
            try:
                c.execute(
                    "SELECT pgtrickle.create_stream_table('public.invalid_graph',%s,'1h','DIFFERENTIAL')",
                    (query,),
                )
            except psycopg.Error as err:
                assert ("LIMIT" if "LIMIT" in query else "generation") in str(err), str(
                    err
                )
            else:
                raise AssertionError(f"unsupported source accepted: {query}")
        for name, query in CHILDREN.items():
            create(c, f"public.{name}", query, "DIFFERENTIAL")
    finally:
        c.execute("RESET ROLE")


def dependencies(c):
    return c.execute(f"""SELECT s.pgt_name,d.source_relid,d.source_type
    FROM pgtrickle.pgt_dependencies d JOIN {e.ENGINE} s USING(pgt_id)
    WHERE s.pgt_schema='public' ORDER BY 1,2""").fetchall()


def delayed(box, c):
    # Read at the chosen cut while a parent differential commits before DVM executes.
    child_id = e.one(c, f"SELECT pgt_id::int FROM {e.ENGINE} WHERE pgt_name='grouped'")
    c.execute(f"SELECT pg_advisory_lock({child_id},1)")
    c.execute(f"CREATE TEMP TABLE group_at_cut AS {CHILDREN['grouped']}")
    parent = e.one(
        c, f"SELECT pgt_id FROM {e.ENGINE} WHERE pgt_schema='ga' AND pgt_name='engine'"
    )
    buffer = f"pgtrickle_changes.changes_pgt_{parent}"
    original_head = e.one(c, f"SELECT max(lsn)::text FROM {buffer}")
    with e.connect(box) as child, ThreadPoolExecutor(1) as pool:

        def execute():
            with child.transaction():
                child.execute("SET LOCAL pg_trickle.test_chaos_for_table='grouped'")
                child.execute("SET LOCAL pg_trickle.test_chaos_phase='input_boundary'")
                return refresh(child, "public", "grouped")

        job = pool.submit(execute)
        try:
            e.wait(
                lambda: (
                    job.done()
                    or e.one(
                        c,
                        f"SELECT EXISTS(SELECT FROM pg_locks WHERE classid={child_id} AND objid=1 AND NOT granted)",
                    )
                )
            )
            if job.done():
                job.result()
                raise AssertionError("child missed bound barrier")
            mutate(c, "ga", 4)
            refresh(c, "ga", "engine")
        finally:
            c.execute(f"SELECT pg_advisory_unlock({child_id},1)")
        cut, _ = job.result()
    observed = json.loads(cut)["sources"][f"pgt_{parent}"]["lsn"]
    assert observed == original_head
    assert e.one(c, f"SELECT max(lsn)>'{observed}'::pg_lsn FROM {buffer}")
    e.log(
        post_frontier_reconstruction=True,
        child_lsn=observed,
        current_head=e.one(c, f"SELECT max(lsn)::text FROM {buffer}"),
    )
    e.equal(c, output(c, "grouped"), "SELECT * FROM group_at_cut")
    assert e.one(c, "SELECT min(lo) FROM grouped") == -1
    assert e.one(c, "SELECT min(amount) FROM ga.source") == -4
    refresh(c, "public", "grouped")
    e.equal(c, CHILDREN["grouped"], output(c, "grouped"))


def replace_with_reader(box, c):
    old = e.one(c, "SELECT ga.selected()")
    with e.connect(box) as rr, e.connect(box) as late:

        def retain():
            rr.execute("SET ROLE graph_owner")
            rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            assert e.one(rr, "SELECT ga.selected()") == old
            rr.execute("PREPARE graph_min AS SELECT min(amount) FROM ga.source")
            assert e.one(rr, "EXECUTE graph_min") == -4
            late.execute("SET ROLE graph_owner")
            late.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            late.execute("SELECT pg_current_snapshot()")

        def during_commit():
            with e.connect(box) as observer:
                assert e.one(observer, "SELECT ga.selected()") == old
                child_before = state(observer, "public", "joined")
                notices = []
                observer.add_notice_handler(
                    lambda notice: notices.append(notice.message_primary)
                )
                observer.execute(
                    "SELECT pgtrickle.refresh_stream_table('public.joined')"
                )
                assert any(
                    "refresh skipped" in message and "already in progress" in message
                    for message in notices
                ), notices
                assert state(observer, "public", "joined") == child_before
            e.log(concurrent_child_refresh="deferred")

        publish(box, c, "ga", lambda w: mutate(w, "ga", 7), retain, during_commit)
        assert e.one(rr, "EXECUTE graph_min") == -4
        assert e.one(c, "SELECT min(amount) FROM ga.source") == -7
        assert e.one(late, "SELECT min(amount) FROM ga.source") == -4
        late.execute("COMMIT")
        c.execute(f"VACUUM (TRUNCATE ON) ga.w{old}")
        assert e.one(c, f"SELECT pg_relation_size('ga.w{old}')") > 0
        rr.execute("COMMIT")
        assert e.one(rr, "EXECUTE graph_min") == -7
    e.log(retained_generation=old, next_generation=e.one(c, "SELECT ga.selected()"))


def retire(c, schema, g, name):
    def safe():
        c.execute(f"VACUUM (TRUNCATE ON) {schema}.w{g}")
        return e.one(c, f"SELECT pg_relation_size('{schema}.w{g}')") == 0

    e.wait(safe)
    assert e.one(c, f"SELECT g<>{g} FROM {schema}.root")
    assert e.one(c, f"SELECT leaf='{name}'::regclass FROM {schema}.slots WHERE g={g}")
    c.execute(f"ALTER TABLE {schema}.generations DETACH PARTITION {name} CONCURRENTLY")
    with c.transaction():
        c.execute(f"DROP TABLE {name},{schema}.w{g} RESTRICT")
        c.execute(f"DELETE FROM {schema}.slots WHERE g={g}")


def exercise(box, c):
    setup(c)
    first = {s: publish(box, c, s) for s in SCHEMAS}
    admissions(c)
    for s in SCHEMAS:
        assert not e.one(
            c, f"SELECT has_table_privilege('graph_owner','{s}.engine','SELECT')"
        )
    try:
        c.execute("SELECT pgtrickle.snapshot_stream_table('ga.engine')")
    except psycopg.Error as error:
        assert "physical snapshots are unavailable" in str(error), str(error)
    else:
        raise AssertionError("physical anchor snapshot was allowed")
    compare_children(c)
    for name in CHILDREN:
        c.execute("SELECT pgtrickle.pause_scheduler(ARRAY[%s])", (f"public.{name}",))
    deps = dependencies(c)
    a, b = (e.one(c, f"SELECT '{schema}.engine'::regclass::oid") for schema in SCHEMAS)
    expected = sorted(
        (name, oid, "STREAM_TABLE")
        for name in CHILDREN
        for oid in ((a, b) if name in ("joined", "combined") else (a,))
    )
    assert deps == expected, deps
    e.log(dependencies=deps)
    for s in SCHEMAS:
        mutate(c, s, 1)
        refresh(c, s, "engine")
    fault(
        c,
        "joined",
        "SET LOCAL pg_trickle.test_chaos_for_table='joined'; SET LOCAL pg_trickle.test_chaos_phase='after_apply'",
        "PGT_TEST_FAILPOINT_REACHED",
    )
    fault(
        c,
        "joined",
        "SET LOCAL pg_trickle.force_full_refresh=on",
        "cannot fall back to FULL",
    )
    paused = state(c, "public", "combined")
    c.execute("CREATE TEMP TABLE combined_at_pause AS SELECT * FROM combined")
    for name in ("joined", "unique_payloads"):
        refresh(c, "public", name)
    compare_children(c, ("grouped", "combined"))
    delayed(box, c)
    replace_with_reader(box, c)
    publish(box, c, "gb", lambda w: mutate(w, "gb", 4))
    fault(
        c,
        "joined",
        "REVOKE SELECT ON ga.source FROM graph_owner",
        "lacks SELECT",
    )
    fault(
        c,
        "combined",
        "REVOKE EXECUTE ON FUNCTION ga.selected() FROM graph_owner",
        "generation selector requires EXECUTE",
    )
    for name in ("joined", "grouped", "unique_payloads", "combined"):
        if name == "combined":
            assert state(c, "public", name) == paused
            e.equal(c, "SELECT * FROM combined", "SELECT * FROM combined_at_pause")
        refresh(c, "public", name)
    compare_children(c)
    c.execute("UPDATE ga.b SET amount=amount+5 WHERE id=16")
    refresh(c, "ga", "engine")
    assert e.one(c, "SELECT left_amount FROM joined WHERE id=16") != e.one(
        c, "SELECT amount FROM ga.source WHERE id=16"
    )
    c.execute("SELECT pgtrickle.reinitialize_stream_table('public.joined')")
    c.execute("SELECT pgtrickle.refresh_stream_table('public.joined')")
    rebuilt = state(c, "public", "joined")
    assert (
        e.one(c, f"SELECT action FROM {e.HISTORY} WHERE refresh_id={rebuilt[1]}")
        == "REINITIALIZE"
    )
    e.log(reinitialized="joined", refresh_id=rebuilt[1])

    e.equal(c, CHILDREN["joined"], output(c, "joined"))
    assert dependencies(c) == deps
    for s in SCHEMAS:
        mutate(c, s, 9)
        refresh(c, s, "engine")
        e.equal(c, PARENTS[s], f"SELECT {COLUMNS} FROM {s}.source")
    for name in CHILDREN:
        refresh(c, "public", name)
    compare_children(c)
    for s, (g, name) in first.items():
        retire(c, s, g, name)
    compare_children(c)
    checkpoint(c)
    assert not inventory(c, "graph_retired")
    assert (
        e.one(c, "SELECT count(*) FROM ga.engine")
        == e.one(c, "SELECT count(*) FROM gb.engine")
        == 0
    )
    assert e.one(c, f"SELECT count(*) FROM {e.HISTORY} WHERE was_full_fallback") == 0
    e.log(passed=True)


def main():
    e.IMAGE = "pg_trickle_e2e:generation-graph"
    container = e.box_for_run().with_command(
        "postgres -c pg_trickle.change_buffer_durability=logged -c pg_trickle.enabled=off"
    )
    with container as box, e.connect(box) as c:
        try:
            exercise(box, c)
        except Exception:
            print(
                box.get_wrapped_container().logs(tail=55).decode(errors="replace"),
                file=sys.stderr,
            )
            raise


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] != ["small"]:
        raise RuntimeError("use small with assertions enabled")
    main()

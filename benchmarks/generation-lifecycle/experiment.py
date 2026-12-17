"""Isolated pg_trickle serving-generation test. No host database or runtime dispatch."""

import json
import math
import os
import secrets
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter as now

import psycopg
from testcontainers.core.container import DockerContainer

from fixture import INDEXES, QUERY, SETUP, WIDE, N

IMAGE = "pg_trickle_e2e:generation-9c21f8d3"
PASSWORD = secrets.token_hex(24)
RESERVE = (768 if WIDE else 16) * 1024**2
CAP = 4 * RESERVE
ENGINE = "pgtrickle.pgt_stream_tables"
HISTORY = "pgtrickle.pgt_refresh_history"


def log(**kw):
    print(json.dumps(kw, default=str), flush=True)


def connect(box):
    for _ in range(180):
        try:
            c = psycopg.connect(
                host="127.0.0.1",
                port=box.get_exposed_port(5432),
                user="postgres",
                password=PASSWORD,
                dbname="postgres",
                autocommit=True,
                connect_timeout=2,
                options="-c statement_timeout=300000 -c lock_timeout=120000",
            )
            if one(
                c, "SELECT EXISTS(SELECT FROM pg_extension WHERE extname='pg_trickle')"
            ):
                return c
            c.close()
        except psycopg.OperationalError:
            pass
        time.sleep(0.25)
    raise RuntimeError("installed extension unavailable")


def one(c, sql):
    return c.execute(sql).fetchone()[0]


def state(c, name):
    return c.execute(f"""SELECT frontier::text, (SELECT max(refresh_id) FROM {HISTORY} h
        WHERE h.pgt_id=s.pgt_id AND status='COMPLETED') FROM {ENGINE} s WHERE pgt_name='{name}'""").fetchone()


def refresh(c, name, full=False):
    before = state(c, name)
    c.execute(f"SELECT pgtrickle.refresh_stream_table('{name}')")
    after = state(c, name)
    h = c.execute(
        f"SELECT action,was_full_fallback FROM {HISTORY} WHERE refresh_id={after[1]}"
    ).fetchone()
    assert (
        after[0]
        and before[0] != after[0]
        and before[1] != after[1]
        and h == (("FULL", True) if full else ("DIFFERENTIAL", False))
    ), (name, before, after, h)
    return after


def setup(c):
    global fields, buffer
    assert one(c, "SHOW pg_trickle.full_refresh_strategy") == "locked"
    log(
        pg=one(c, "SELECT version()"),
        extension=one(
            c, "SELECT extversion FROM pg_extension WHERE extname='pg_trickle'"
        ),
        n=N,
        preload=one(c, "SHOW shared_preload_libraries"),
        durability=one(c, "SHOW pg_trickle.change_buffer_durability"),
    )
    c.execute(SETUP)
    for name, query, mode in [
        ("engine", QUERY, "AUTO"),
        ("gold_a", "SELECT satz_id,payload_001 FROM public.engine", "DIFFERENTIAL"),
        ("gold_b", "SELECT satz_id,payload_001 FROM public.engine", "DIFFERENTIAL"),
    ]:
        c.execute(
            "SELECT pgtrickle.create_stream_table(%s,%s,'1h',%s,cdc_mode=>'TRIGGER')",
            (name, query, mode),
        )
    c.execute("SELECT pgtrickle.pause_scheduler(ARRAY['engine','gold_a','gold_b'])")
    fields = one(
        c,
        """SELECT string_agg(quote_ident(attname),',' ORDER BY attnum) FROM pg_attribute
        WHERE attrelid='engine'::regclass AND attnum>0 AND NOT attisdropped AND attname NOT LIKE '__pgt_%'""",
    )
    assert len(fields.split(",")) == (61 if WIDE else 10), fields
    buffer = "pgtrickle_changes.changes_pgt_" + str(
        one(c, f"SELECT pgt_id FROM {ENGINE} WHERE pgt_name='engine'")
    )
    log(buffer=buffer, frontier=state(c, "engine"), child=state(c, "gold_a"))
    assert one(
        c, f"SELECT relpersistence='p' FROM pg_class WHERE oid='{buffer}'::regclass"
    )
    c.execute(f"""CREATE ROLE reporter;
        CREATE TABLE slots(g int PRIMARY KEY,charge bigint,leaf oid,marker oid);
        CREATE TABLE root(singleton bool PRIMARY KEY CHECK(singleton),g int REFERENCES slots);
        CREATE TABLE generations(g int NOT NULL,LIKE engine) PARTITION BY LIST(g);
        CREATE VIEW live WITH (security_barrier=true) AS SELECT {fields} FROM generations
           WHERE g=(SELECT g FROM root);
        CREATE VIEW report AS SELECT satz_id,payload_001 FROM live;
        GRANT SELECT ON live,report TO reporter;""")


def mutate(c, num):
    c.execute(
        f"UPDATE stable_source_a SET payload_001='revision-{num}' WHERE satz_id=1"
    )
    c.execute(f"UPDATE stable_source_b SET payload_001='right-{num}' WHERE satz_id={N}")
    if not num:
        c.execute("DELETE FROM stable_source_a WHERE satz_id=2")
        c.execute(
            f"INSERT INTO stable_source_a SELECT fa_nr_src,{N + 1},erst_ae_dat,satz_art,kto_nr,stat_menge,ges_wert,konto_roh,ingested_at,"
            + ",".join(f"payload_{i:03}" for i in range(1, 53 if WIDE else 2))
            + " FROM stable_source_a WHERE satz_id=3"
        )


def box_for_run():
    os.environ["TESTCONTAINERS_RYUK_DISABLED"] = "true"
    name = f"pgtrickle-generation-{N}-{secrets.token_hex(6)}"
    log(container=name)
    box = (
        DockerContainer(IMAGE)
        .with_name(name)
        .with_env("POSTGRES_PASSWORD", PASSWORD)
        .with_command("postgres -c pg_trickle.change_buffer_durability=logged")
    )
    box.ports["5432"] = ("127.0.0.1", None)
    return box


def ms(t):
    return round((now() - t) * 1000, 3)


def wal(c):
    return one(c, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint")


def size(c):
    return one(c, "SELECT pg_database_size(current_database())")


def unmapped(c):
    unmatched = one(
        c,
        """WITH db AS (SELECT 'base/'||oid AS dir FROM pg_database WHERE datname=current_database())
        SELECT coalesce(sum((pg_stat_file(dir||'/'||name,true)).size),0)::bigint
        FROM db, LATERAL pg_ls_dir(dir) name
        WHERE name ~ '^[0-9]+$' AND CASE WHEN name ~ '^[0-9]+$' THEN pg_filenode_relation(0,name::oid) IS NULL ELSE false END""",
    )
    return unmatched


def storage(c, label):
    unmatched = unmapped(c)
    log(
        storage=label,
        db=size(c),
        wal_dir=one(c, "SELECT sum(size)::bigint FROM pg_ls_waldir()"),
        unmapped=unmatched,
        relations=c.execute(f"""SELECT relname,pg_total_relation_size(oid) FROM pg_class WHERE oid IN (
        'engine'::regclass,'gold_a'::regclass,'gold_b'::regclass,'{buffer}'::regclass)
         OR oid IN (SELECT leaf FROM slots) ORDER BY 1""").fetchall(),
    )
    assert size(c) < CAP
    if label != "publish-restart":
        assert unmatched == 0, label


def reserve(c, g, cap=CAP):
    with c.transaction():
        c.execute("LOCK TABLE slots IN SHARE ROW EXCLUSIVE MODE")
        n, held = c.execute(
            "SELECT count(*),coalesce(sum(charge),0) FROM slots"
        ).fetchone()
        if n >= 2:
            return "slots"
        if unmapped(c):
            return "quarantine"
        if size(c) + held + RESERVE > cap:
            return "bytes"
        c.execute(f"INSERT INTO slots(g,charge) VALUES({g},{RESERVE})")
        c.execute(
            f"CREATE TABLE l{g}(LIKE generations INCLUDING CONSTRAINTS,CHECK(g={g}))"
        )
        c.execute(f"CREATE TABLE w{g} AS SELECT 1 AS pin")
        c.execute(
            f"UPDATE slots SET leaf='l{g}'::regclass,marker='w{g}'::regclass WHERE g={g}"
        )
    return "ok"


def indexes(c, g):
    for suffix in INDEXES:
        c.execute(f"CREATE INDEX ON l{g} " + suffix)


def identity(c, g, failed):
    return one(
        c,
        f"""SELECT EXISTS(SELECT FROM slots WHERE g={g} AND leaf='l{g}'::regclass
        AND marker='w{g}'::regclass AND charge={RESERVE if failed else 0})""",
    )


def drop(c, g, failed=False):
    c.execute("LOCK TABLE slots IN SHARE ROW EXCLUSIVE MODE")
    c.execute(f"LOCK TABLE l{g},w{g} IN ACCESS EXCLUSIVE MODE NOWAIT")
    assert identity(c, g, failed)
    assert one(c, "SELECT g FROM root FOR UPDATE") == (g - 1 if failed else g + 1)
    assert one(
        c, f"SELECT NOT EXISTS(SELECT FROM pg_inherits WHERE inhrelid='l{g}'::regclass)"
    )
    if not failed:
        assert one(c, f"SELECT pg_relation_size('w{g}')") == 0
    c.execute(f"DROP TABLE l{g},w{g} RESTRICT")
    assert c.execute(f"DELETE FROM slots WHERE g={g}").rowcount == 1


def eligible(c, g):
    assert identity(c, g, False)
    assert one(c, "SELECT g FROM root") == g + 1
    c.execute(f"VACUUM (TRUNCATE ON) w{g}")
    return one(c, f"SELECT pg_relation_size('w{g}')") == 0


def wait(check):
    deadline = now() + 240
    while not check():
        if now() > deadline:
            raise TimeoutError("barrier")
        time.sleep(0.01)


def restart(box, c):
    raw = box.get_wrapped_container()
    raw.kill(signal="SIGKILL")
    raw.wait(timeout=20)
    raw.start()
    c.close()
    return connect(box)


def interrupt(box, c, action, kill, index=False):
    with connect(box) as worker, ThreadPoolExecutor(1) as pool:
        pid = worker.info.backend_pid

        def run():
            if index:
                worker.execute(
                    "CREATE INDEX CONCURRENTLY interrupted ON l1 (index_gate(satz_id))"
                )
            else:
                with worker.transaction():
                    action(worker)
                    worker.execute("SELECT pg_sleep(300)")

        if index:
            c.execute("SELECT pg_advisory_lock(7714)")
        future = pool.submit(run)

        def ready():
            if future.done():
                future.result()
            if index:
                return one(
                    c,
                    f"""SELECT EXISTS(SELECT FROM pg_stat_progress_create_index i
                    JOIN pg_locks l USING(pid) WHERE pid={pid} AND relid='l1'::regclass
                    AND phase LIKE 'building index%' AND locktype='advisory' AND NOT granted)""",
                )
            return one(
                c,
                f"SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid={pid} AND wait_event='PgSleep')",
            )

        wait(ready)
        if kill:
            c = restart(box, c)
        else:
            assert one(c, f"SELECT pg_cancel_backend({pid})")
        try:
            future.result()
        except psycopg.Error as e:
            if kill:
                assert isinstance(e, psycopg.OperationalError)
            else:
                assert e.sqlstate == "57014"
        else:
            raise AssertionError("missed fault")
        if index and not kill:
            assert one(c, "SELECT pg_advisory_unlock(7714)")
    return c


def equal(c, left, right):
    assert one(
        c,
        f"""WITH x AS ({left}),y AS ({right}),
    a AS (SELECT record_send(x) FROM x),b AS (SELECT record_send(y) FROM y)
    SELECT NOT EXISTS((TABLE a EXCEPT ALL TABLE b) UNION ALL (TABLE b EXCEPT ALL TABLE a))""",
    ), (left[:90], right[:90])


def check_parent(c, late=False):
    expected = f"SELECT * FROM ({QUERY}) s" + (
        f" WHERE satz_id<>{N + 2}" if late else ""
    )
    equal(c, expected, "SELECT * FROM live")
    equal(c, f"SELECT {fields} FROM engine", "SELECT * FROM live")
    equal(
        c,
        f"SELECT __pgt_row_id,{fields} FROM engine",
        f"SELECT __pgt_row_id,{fields} FROM generations WHERE g=(SELECT g FROM root)",
    )


def initial(c):
    assert reserve(c, 0) == "ok"
    indexes(c, 0)
    with c.transaction():
        c.execute("INSERT INTO l0 SELECT 0,e.* FROM engine e")
        c.execute("ALTER TABLE generations ATTACH PARTITION l0 FOR VALUES IN (0)")
        c.execute("INSERT INTO root VALUES(true,0)")
        c.execute("UPDATE slots SET charge=0")
    c.execute(
        "CREATE FUNCTION index_gate(bigint) RETURNS bigint LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN PERFORM pg_advisory_xact_lock(7714); RETURN $1; END $$"
    )
    check_parent(c)
    for child in ("gold_a", "gold_b"):
        check_child(c, child)
    storage(c, "baseline")


def check_child(c, name):
    equal(c, "SELECT * FROM report", f"SELECT satz_id,payload_001 FROM {name}")


def publish(c, g=1):
    started = now()
    base = size(c)
    assert identity(c, g, True)
    c.execute("SET LOCAL pg_trickle.force_full_refresh=on")
    t = now()
    after = refresh(c, "engine", True)
    engine_ms = ms(t)
    assert one(
        c,
        "SELECT count(*)=2 FROM pg_locks WHERE pid=pg_backend_pid() AND relation IN ('stable_source_a'::regclass,'stable_source_b'::regclass) AND mode='ShareLock' AND granted",
    )
    t = now()
    assert c.execute(f"INSERT INTO l{g} SELECT {g},e.* FROM engine e").rowcount == N
    copy = ms(t)
    t = now()
    c.execute(f"ALTER TABLE generations ATTACH PARTITION l{g} FOR VALUES IN ({g})")
    attach = ms(t)
    assert (
        one(
            c,
            f"SELECT count(*) FROM pg_index WHERE indrelid='l{g}'::regclass AND indisvalid",
        )
        == 5
    )
    used = size(c)
    if used >= CAP or used - base > RESERVE:
        raise RuntimeError("storage admission exceeded")
    t = now()
    assert c.execute(f"UPDATE root SET g={g} WHERE g={g - 1}").rowcount == 1
    assert c.execute(f"DELETE FROM w{g - 1}").rowcount == 1
    c.execute(f"UPDATE slots SET charge=0 WHERE g={g}")
    return {
        "locked_full_cdc_ms": engine_ms,
        "indexed_copy_ms": copy,
        "attach_ms": attach,
        "pointer_ms": ms(t),
        "precommit_ms": ms(started),
        "frontier": after,
        "db_bytes": used,
    }


def snapshot(c):
    return (
        state(c, "engine"),
        state(c, "gold_a"),
        state(c, "gold_b"),
        one(c, "SELECT g FROM root"),
        one(c, f"SELECT count(*) FROM {buffer}"),
    )


def faults(box, c):
    before = snapshot(c)
    assert reserve(c, 1, RESERVE) == "bytes"
    for kill in (False, True):
        assert reserve(c, 1) == "ok"
        c.execute("INSERT INTO l1 SELECT 1,e.* FROM engine e")
        c = interrupt(box, c, None, kill, True)
        assert one(
            c,
            "SELECT NOT indisvalid FROM pg_index WHERE indexrelid='interrupted'::regclass AND indrelid='l1'::regclass",
        )
        with c.transaction():
            drop(c, 1, True)
        assert before == snapshot(c)
        storage(c, f"index-{'restart' if kill else 'cancel'}")
    mutate(c, 0)
    # Durable independent snapshots survive the publication crash.
    c.execute(f"CREATE TABLE saved_input AS TABLE {source_buffer(c)}")
    c.execute(f"CREATE TABLE saved_output AS TABLE {buffer}")
    for kill in (False, True):
        assert reserve(c, 1) == "ok"
        indexes(c, 1)
        c = interrupt(box, c, publish, kill)
        assert before == snapshot(c)
        assert (
            one(c, "SELECT count(*) FROM w0") == 1
            and one(c, "SELECT count(*) FROM l1") == 0
        )
        assert (
            one(
                c,
                "SELECT count(*) FROM pg_inherits WHERE inhparent='generations'::regclass",
            )
            == 1
        )
        equal(c, f"SELECT * FROM {source_buffer(c)}", "SELECT * FROM saved_input")
        equal(c, f"SELECT * FROM {buffer}", "SELECT * FROM saved_output")
        equal(c, f"SELECT {fields} FROM engine", "SELECT * FROM live")
        equal(c, f"SELECT {fields} FROM l0", "SELECT * FROM live")
        for child in ("gold_a", "gold_b"):
            check_child(c, child)
        with c.transaction():
            drop(c, 1, True)
        storage(c, f"publish-{'restart' if kill else 'cancel'}")
    return c


def source_buffer(c):
    return one(
        c,
        """SELECT format('pgtrickle_changes.%I','changes_'||coalesce(source_stable_name,source_relid::text))
        FROM pgtrickle.pgt_change_tracking WHERE source_relid='stable_source_a'::regclass""",
    )


def writer(c, observer, pid, done):
    # Do not make the manual safe-bound check race an already active writer.
    wait(
        lambda: (
            done.is_set()
            or one(
                observer,
                f"""SELECT EXISTS(SELECT FROM pg_locks WHERE pid={pid}
        AND relation='stable_source_a'::regclass AND mode='ShareLock' AND granted)""",
            )
        )
    )
    if done.is_set():
        raise AssertionError("writer missed fence")
    t = now()
    cols = ",".join(f"payload_{i:03}" for i in range(1, 53 if WIDE else 2))
    c.execute(f"""INSERT INTO stable_source_a SELECT fa_nr_src,{N + 2},erst_ae_dat,satz_art,kto_nr,
        stat_menge,ges_wert,konto_roh,ingested_at,{cols} FROM stable_source_a WHERE satz_id=3""")
    return ms(t)


def reader(c, done, samples, old, point):
    c.execute("SET ROLE reporter")
    c.execute("SET statement_timeout='2s'")
    if point:
        c.execute(
            "PREPARE lookup(bigint) AS SELECT payload_001 FROM report WHERE satz_id=$1"
        )
    c.execute("SET plan_cache_mode=force_generic_plan")
    sql = (
        "EXECUTE lookup(1)"
        if point
        else "SELECT max(payload_001) FILTER(WHERE satz_id=1),count(*),sum(satz_id) FROM live"
    )
    latest = False
    while not done.is_set():
        t = now()
        row = c.execute(sql).fetchone()
        duration = ms(t)
        assert row[0] in (old, "revision-0")
        new = row[0] == "revision-0"
        assert new or not latest
        if not point:
            assert row[1:] == (N, N * (N + 1) // 2 + (N - 1 if new else 0)), row
        latest = new
        samples.append((t, duration, new))
        time.sleep(0.002)


def latency(values):
    v = sorted(values)
    assert v
    return {
        "n": len(v),
        "p95": v[math.ceil(len(v) * 0.95) - 1],
        "p99": v[math.ceil(len(v) * 0.99) - 1],
        "maximum": v[-1],
        "at_least_50ms": sum(x >= 50 for x in v),
    }


def measured(box, c):
    old = one(c, "SELECT payload_001 FROM report WHERE satz_id=1")
    assert one(c, f"SELECT count(*) FROM {buffer} WHERE action<>'S'") == 0
    wal0 = wal(c)
    t = now()
    assert reserve(c, 1) == "ok"
    reserve_ms = ms(t)
    t = now()
    indexes(c, 1)
    index_ms = ms(t)
    done = threading.Event()
    samples = [[], []]
    with (
        connect(box) as r1,
        connect(box) as r2,
        connect(box) as rr,
        connect(box) as late,
        connect(box) as w,
        connect(box) as obs,
        ThreadPoolExecutor(3) as pool,
    ):
        for r in (rr, late):
            r.execute("SET ROLE reporter")
            r.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            r.execute("SELECT pg_current_snapshot()")
        assert one(rr, "SELECT payload_001 FROM report WHERE satz_id=1") == old
        jobs = [
            pool.submit(reader, r, done, samples[i], old, i == 0)
            for i, r in enumerate((r1, r2))
        ]
        try:
            wait(
                lambda: all(len(s) >= 3 for s in samples) or any(j.done() for j in jobs)
            )
            assert all(samples)
            pid = c.info.backend_pid
            write = pool.submit(writer, w, obs, pid, done)
            t = now()
            with c.transaction():
                phases = publish(c)
                wait(
                    lambda: (
                        one(
                            c,
                            f"SELECT {pid}=ANY(pg_blocking_pids({w.info.backend_pid}))",
                        )
                        or write.done()
                    )
                )
                assert not write.done()
                commit = now()
            end = now()
            committed = ms(commit)
            writer_ms = write.result()
            wait(lambda: all(s[-1][2] for s in samples) or any(j.done() for j in jobs))
            for r in (rr, late):
                assert one(r, "SELECT payload_001 FROM report WHERE satz_id=1") == old
            rr.execute("COMMIT")
            assert not eligible(c, 0)
            assert reserve(c, 2) == "slots"
            late.execute("COMMIT")
        finally:
            done.set()
            for j in jobs:
                j.result()
        for label, s in zip(("prepared", "scan"), samples, strict=True):
            assert s[-1][2] and not s[0][2]
            log(
                reader=label,
                overall=latency([d for _, d, _ in s]),
                refresh=latency(
                    [d for start, d, _ in s if start < end and start + d / 1000 > t]
                ),
            )
        log(
            **phases,
            reserve_ms=reserve_ms,
            index_ms=index_ms,
            commit_ms=committed,
            transaction_ms=round(1000 * (end - t), 3),
            complete_ms=round(reserve_ms + index_ms + 1000 * (end - t), 3),
            writer_ms=writer_ms,
            wal_interval=wal(c) - wal0,
        )
    src = source_buffer(c)
    key = one(c, "SELECT 'stable_source_a'::regclass::oid::text")
    bound = checkpoint(c, "engine")[key]["lsn"]
    assert one(
        c,
        f"""SELECT count(*)=1 FROM {src} WHERE source_xid IS NOT NULL
        AND action='I' AND satz_id={N + 2} AND lsn>'{bound}'::pg_lsn""",
    ), bound
    assert one(c, f"SELECT count(*) FROM engine WHERE satz_id={N + 2}") == 0
    check_parent(c, True)
    storage(c, "published")


def signed(c, cycle):
    expected = 6 if cycle == 0 else (5 if cycle == 1 else 4)
    assert one(c, "SELECT count(*) FROM batch") == expected
    # Reconstruct signed differences independently from complete binary images.
    cols = f"__pgt_row_id,{fields}"
    before = f"SELECT {cols} FROM l{0 if cycle == 0 else 1}"
    after = f"SELECT {cols} FROM engine"
    for action, left, right in (("D", before, after), ("I", after, before)):
        assert one(
            c,
            f"""WITH oldset AS ({left}),newset AS ({right}),images AS
           (SELECT {cols} FROM batch WHERE action='{action}'),
           expected AS (SELECT record_send(oldset) FROM oldset EXCEPT ALL SELECT record_send(newset) FROM newset),
           actual AS (SELECT record_send(images) FROM images)
           SELECT NOT EXISTS((TABLE expected EXCEPT ALL TABLE actual) UNION ALL (TABLE actual EXCEPT ALL TABLE expected))""",
        ), action


def checkpoint(c, name):
    return json.loads(state(c, name)[0])["sources"]


def propagate(c, cycle):
    last = one(c, "SELECT max(lsn)::text FROM batch")
    for child in ("gold_a", "gold_b"):
        if child == "gold_b" and cycle == 0:
            assert state(c, child) == paused
            equal(
                c,
                "SELECT satz_id,payload_001 FROM l0",
                "SELECT satz_id,payload_001 FROM gold_b",
            )
            equal(c, f"SELECT * FROM {buffer} WHERE action<>'S'", "SELECT * FROM batch")
            log(paused=child, frontier=paused)
            continue
        if child == "gold_b" and cycle == 1:
            assert state(c, child) == paused
        w = wal(c)
        start = now()
        result = refresh(c, child)
        elapsed = ms(start)
        diff = wal(c) - w
        entries = checkpoint(c, child)
        assert len(entries) == 1 and next(iter(entries.values()))["lsn"] == last, (
            child,
            entries,
            last,
        )
        check_child(c, child)
        log(cycle=cycle, child=child, ms=elapsed, wal_interval=diff, frontier=result)


def differential(c, num):
    mutate(c, num)
    before = wal(c)
    start = now()
    with c.transaction():
        # Single publisher, children idle. Identify just the images produced in this call.
        c.execute(
            f"CREATE TEMP TABLE prior ON COMMIT DROP AS SELECT change_id FROM {buffer}"
        )
        c.execute("SET LOCAL pg_trickle.refresh_strategy='differential'")
        action = refresh(c, "engine")
        engine_ms = ms(start)
        c.execute(
            f"CREATE TEMP TABLE batch AS SELECT * FROM {buffer} WHERE change_id NOT IN (SELECT change_id FROM prior)"
        )
        oracle = now()
        signed(c, num)
        oracle_ms = ms(oracle)
        t = now()
        gone = c.execute("""DELETE FROM l1 l USING batch d WHERE d.action='D'
            AND pgtrickle.row_probe_v1(l.__pgt_row_id)=pgtrickle.row_probe_v1(d.__pgt_row_id)
            AND l.__pgt_row_id=d.__pgt_row_id""").rowcount
        assert gone == 2
        cols = f"__pgt_row_id,{fields}"
        assert c.execute(
            f"INSERT INTO l1(g,{cols}) SELECT 1,{cols} FROM batch WHERE action='I'"
        ).rowcount == (3 if num == 1 else 2)
    log(
        cycle=num,
        engine_ms=engine_ms,
        serving_apply_commit_ms=ms(t),
        signed_oracle_ms=oracle_ms,
        transaction_ms=ms(start),
        wal_interval=wal(c) - before,
        frontier=action,
    )
    check_parent(c)
    propagate(c, num)
    c.execute("DROP TABLE batch")


def retire(box, c):
    wait(lambda: eligible(c, 0))
    t = now()
    c.execute("ALTER TABLE generations DETACH PARTITION l0 CONCURRENTLY")
    log(detach_ms=ms(t))
    before = snapshot(c)
    for kill in (False, True):
        c = interrupt(box, c, lambda x: drop(x, 0), kill)
        assert before == snapshot(c) and identity(c, 0, False)
        assert reserve(c, 2) == "slots"
        check_parent(c, True)
        check_child(c, "gold_a")
        equal(
            c,
            "SELECT satz_id,payload_001 FROM l0",
            "SELECT satz_id,payload_001 FROM gold_b",
        )
        storage(c, "retire-restart" if kill else "retire-cancel")
    start = now()
    with c.transaction():
        drop(c, 0)
    log(retire_ms=ms(start))
    assert one(c, "SELECT count(*) FROM slots") == 1
    return c


def main():
    global paused
    if not __debug__ or sys.argv[1] not in ("small", "wide"):
        raise RuntimeError("use small or wide with assertions enabled")
    with box_for_run() as box:
        c = connect(box)
        setup(c)
        initial(c)
        c = faults(box, c)
        if unmapped(c):
            assert reserve(c, 1) == "quarantine"
            log(fail_closed="unmapped storage after interrupted private FULL")
        c.close()
    with box_for_run() as box:
        c = connect(box)
        setup(c)
        initial(c)
        paused = state(c, "gold_b")
        mutate(c, 0)
        measured(box, c)
        c.execute(
            f"CREATE TEMP TABLE batch AS SELECT * FROM {buffer} WHERE action<>'S'"
        )
        signed(c, 0)
        propagate(c, 0)
        c.execute("DROP TABLE batch")
        c = retire(box, c)
        for cycle in range(1, 6):
            differential(c, cycle)
        storage(c, "final")
        log(passed=True, cycles=5)
        c.close()


if __name__ == "__main__":
    main()

"""Run bounded traffic and compare settled source and consumer cuts."""

import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import lifecycle as life
import scheduled_wide as w

e, s = w.e, w.s


def identity_query(query):
    return " UNION ALL ".join(
        f"""SELECT pgtrickle.encode_row_id_v3('SET_KEY',
    ROW({i},pgtrickle.encode_row_id_v3('SCAN_KEY',ROW(satz_id)))) AS __pgt_row_id,q.*
    FROM ({branch}) q"""
        for i, branch in enumerate(query.split(" UNION ALL "), 1)
    )


def verify(c, heads, label):
    with c.transaction():
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        actual = e.checkpoint(c, "engine")
        assert len(heads) == 2 and all(
            life.wal_number(actual[k]["lsn"]) >= life.wal_number(v)
            for k, v in heads.items()
        ), (heads, actual)
        e.equal(c, identity_query(w.QUERY), "SELECT * FROM ga.source")
        for name, q in [("silver", w.SILVER), ("gold", w.GOLD)]:
            e.equal(
                c,
                q.replace("ga.source", f"({w.QUERY}) src"),
                f"SELECT {'satz_id,ges_wert,payload_001' if name == 'silver' else 'fa_nr_src,n,total'} FROM {name}",
            )
        e.log(
            exact=label,
            heads=heads,
            frontiers={n: e.checkpoint(c, n) for n in ("engine", "silver", "gold")},
            db=e.size(c),
            storage=c.execute(
                """SELECT g,charge,pg_table_size(leaf),pg_indexes_size(leaf),pg_total_relation_size(marker) FROM ga.slots ORDER BY g"""
            ).fetchall(),
            changes=e.one(
                c,
                "SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class WHERE relnamespace='pgtrickle_changes'::regnamespace AND relkind='r'",
            ),
            temp_written=e.one(
                c,
                "SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()",
            ),
        )


def observe(box, stop):
    with e.connect(box) as c:
        buffers = c.execute("""SELECT source_relid::text,
            format('pgtrickle_changes.%I','changes_'||coalesce(source_stable_name,source_relid::text))
            FROM pgtrickle.pgt_change_tracking
            WHERE source_relid IN ('stable_source_a'::regclass,'stable_source_b'::regclass)""").fetchall()
        assert len(buffers) == 2
        next_sample = 0
        while not stop.wait(0.02):
            if e.now() > next_sample:
                data = c.execute("""SELECT pg_database_size(current_database()),(SELECT sum(size)::bigint FROM pg_ls_waldir()),
                 (SELECT coalesce(sum(size),0)::bigint FROM pg_ls_tmpdir()),
                 (SELECT array_agg(worker_pid) FROM pgtrickle.pgt_scheduler_jobs WHERE status='RUNNING'),
                 (SELECT state FROM pgtrickle.pgt_shadow_builds ORDER BY build_id DESC LIMIT 1),
                 (SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class WHERE relnamespace='pgtrickle_changes'::regnamespace AND relkind='r'),
                 (SELECT count(*) FROM pg_stat_activity WHERE backend_type='autovacuum worker'),
                 (SELECT pin_frontier->'sources' FROM pgtrickle.pgt_shadow_builds ORDER BY build_id DESC LIMIT 1),
                 (SELECT coalesce(sum(charge),0)::bigint FROM ga.slots),
                 (SELECT coalesce(sum(charge),0)::bigint FROM ga.intent),
                 (SELECT sum(pg_total_relation_size(leaf))::bigint FROM ga.slots)""").fetchone()
                pins = data[7] or {}
                pinned = {}
                for oid, table in buffers:
                    floor = pins.get(oid, {}).get("lsn")
                    pinned[oid] = c.execute(
                        f"""SELECT count(*),count(*) FILTER(WHERE lsn> %s::pg_lsn),pg_total_relation_size('{table}')
                        FROM {table}""",
                        (floor,),
                    ).fetchone()
                e.log(t=e.now(), sample=data, buffers=pinned)
                assert data[0] < 3 * 1024**3 and sum(data[:3]) < 7.5 * 1024**3
                next_sample = e.now() + 0.5
            rows = c.execute("""SELECT l.pid,l.relation::regclass::text,l.mode,l.locktype,
            pg_blocking_pids(l.pid),b.build_id,b.state,b.worker_pid,b.helper_pid
            FROM pg_locks l LEFT JOIN pgtrickle.pgt_shadow_builds b ON b.state NOT IN ('COMPLETED','FAILED','ABORTED')
            WHERE NOT l.granted""").fetchall()
            if rows:
                e.log(t=e.now(), waiting=rows)


def readers(box, stop, query):
    samples = []
    with e.connect(box) as c:
        pid = c.info.backend_pid
        e.log(reader=pid, query=query)
        c.execute("SET statement_timeout='3s'")
        while not stop.wait(0.03):
            t = e.now()
            relation = (
                "ga.generations"
                if "ga.source" in query
                else query.split(" FROM ")[1].split()[0]
            )
            with c.transaction():
                c.execute(f"LOCK TABLE {relation} IN ACCESS SHARE MODE NOWAIT")
                c.execute(query).fetchall()
            samples.append(e.ms(t))
    assert samples
    samples.sort()
    e.log(
        reader=pid,
        n=len(samples),
        p50=samples[len(samples) // 2],
        p99=samples[int(len(samples) * 0.99)],
        maximum=samples[-1],
    )


def probe_sources(box, stop):
    # Cover gaps between the matched batches without changing their CDC window.
    with e.connect(box) as c:
        durations = []
        c.execute("SET lock_timeout='100ms'")
        e.log(probe=c.info.backend_pid)
        while not stop.wait(0.02):
            start = e.now()
            with c.transaction():
                c.execute(
                    "LOCK TABLE stable_source_a,stable_source_b IN ROW EXCLUSIVE MODE"
                )
            durations.append(e.ms(start))
            if durations[-1] >= 5:
                e.log(probe=c.info.backend_pid, t=start, roundtrip_ms=durations[-1])
        durations.sort()
        n = len(durations)
        assert n
        e.log(
            probe=c.info.backend_pid,
            attempts=n,
            p50=durations[n // 2],
            p99=durations[int(n * 0.99)],
            max_ms=durations[-1],
        )


def other(box, stop):
    with e.connect(box) as c:
        while not stop.is_set():
            start = e.now()
            value = e.one(c, "UPDATE ordinary_src SET amount=amount+1 RETURNING amount")
            e.wait(lambda value=value: e.one(c, "SELECT amount FROM ordinary") == value)
            e.log(ordinary=value, ms=e.ms(start))
            stop.wait(max(0, 10 - (e.now() - start)))


def writer_lock(c, table):
    start = e.now()
    c.execute(f"LOCK TABLE {table} IN ROW EXCLUSIVE MODE NOWAIT")
    e.log(t=start, nowait_ms=e.ms(start), writer=c.info.backend_pid, relation=table)


def writer(box, branch, offset):
    with e.connect(box) as c:
        table = "stable_source_" + branch
        for i in range(3):
            start = e.now()
            lo = offset + 1000 * i
            with c.transaction():
                writer_lock(c, table)
                c.execute(
                    f"UPDATE {table} SET ges_wert=ges_wert+1 WHERE satz_id>{lo} AND satz_id<={lo + 998}"
                )
                c.execute(f"DELETE FROM {table} WHERE satz_id={lo + 999}")
                c.execute(f"""INSERT INTO {table} SELECT fa_nr_src,{lo + 30001},erst_ae_dat,satz_art,kto_nr,stat_menge,ges_wert,konto_roh,ingested_at,
                    {",".join(f"payload_{j:03}" for j in range(1, 53))} FROM {table} WHERE satz_id={lo + 1000}""")
            e.log(writer=c.info.backend_pid, batch=i, t=start, ms=e.ms(start))
            if i < 2:
                time.sleep(5)


def campaign(box, c, heads, initial):
    verify(c, heads, "bootstrap")

    s.set_paused(c, True, "public.gold")
    paused = e.checkpoint(c, "gold")
    c.execute("CREATE TEMP TABLE paused AS TABLE gold")
    with e.connect(box) as old, ThreadPoolExecutor(8) as pool:
        old.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        prior = e.one(old, "SELECT ges_wert FROM ga.source WHERE satz_id=1")
        stop = Event()
        tasks = [
            pool.submit(probe_sources, box, stop),
            pool.submit(observe, box, stop),
            pool.submit(other, box, stop),
        ]
        for query in (
            "SELECT * FROM ga.source WHERE satz_id=1",
            "SELECT count(*) FROM silver WHERE satz_id BETWEEN 1 AND 200",
            "SELECT * FROM gold WHERE fa_nr_src BETWEEN 1 AND 20",
        ):
            tasks.append(pool.submit(readers, box, stop, query))
        try:
            s.direct.lock(c, 103)
            start = e.now()
            wal = e.wal(c)
            with c.transaction():
                s.enqueue(c, "ga", 2)
                c.execute(
                    "UPDATE stable_source_a SET ges_wert=ges_wert+1 WHERE satz_id=1"
                )
            e.wait(
                lambda: any(
                    r[1] in ("BUILDING", "FAILED", "ABORTED") for r in w.builds(c)
                )
            )
            assert w.builds(c)[-1][1] == "BUILDING", w.builds(c)
            writers = [
                pool.submit(writer, box, b, o) for b, o in [("a", 0), ("b", 10000)]
            ]
            for task in writers:
                task.result()
            heads = life.source_heads(c)
            s.wait_gate(c, 103)
            e.log(gate=e.ms(start), heads=heads, builds=w.builds(c))
            s.direct.release(c, 103)
            receipt = w.complete(c, 2)
            assert w.builds(c)[-1][8:10] == (1, 11988), w.builds(c)
            e.log(
                full_ms=e.ms(start),
                wal=e.wal(c) - wal,
                builds=w.builds(c),
                db=e.size(c),
            )
        finally:
            stop.set()
        for task in tasks:
            task.result()
        assert e.one(old, "SELECT ges_wert FROM ga.source WHERE satz_id=1") == prior
        assert e.checkpoint(c, "gold") == paused
        e.equal(c, "TABLE paused", "TABLE gold")
        from wide_cycles import cycles

        cycles(box, c, old, heads, receipt, initial)

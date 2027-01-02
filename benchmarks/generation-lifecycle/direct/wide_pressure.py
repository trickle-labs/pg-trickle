"""Continuous insert traffic across the entire scheduled replacement FULL."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import wide_load as load

w, e, s, life = load.w, load.e, load.s, load.life


def ingest(box, stop, branch, offset):
    with e.connect(box) as c:
        for i in range(10):
            started = e.now()
            with c.transaction():
                table = f"stable_source_{branch}"
                lock = e.now()
                c.execute(f"LOCK TABLE {table} IN ROW EXCLUSIVE MODE")
                elapsed = e.ms(lock)
                result = c.execute(f"""INSERT INTO {table} SELECT fa_nr_src,satz_id+{30000 + i * 20000},erst_ae_dat,satz_art,kto_nr,stat_menge,ges_wert,konto_roh,ingested_at,
                    {",".join(f"payload_{j:03}" for j in range(1, 53))} FROM {table} WHERE satz_id BETWEEN {offset + 1} AND {offset + 1000}""")
                assert result.rowcount == 1000
                heads = life.source_heads(c)
            e.log(
                writer=c.info.backend_pid,
                branch=branch,
                batch=i,
                lock_ms=elapsed,
                t=started,
                ms=e.ms(started),
                heads=heads,
            )
            if stop.wait(15):
                return
        raise TimeoutError("writer batch cap")


def pressure(box, c, heads, initial):
    load.verify(c, heads, "bootstrap")
    stop = Event()
    with ThreadPoolExecutor(8) as pool:
        tasks = [
            pool.submit(load.observe, box, stop),
            pool.submit(load.other, box, stop),
        ]
        for table, key in [
            ("ga.source", "satz_id"),
            ("silver", "satz_id"),
            ("gold", "fa_nr_src"),
        ]:
            tasks.append(
                pool.submit(
                    load.readers,
                    box,
                    stop,
                    f"SELECT {key} FROM {table} WHERE {key} BETWEEN 1 AND 20",
                )
            )
        try:
            s.direct.lock(c, 108)
            s.set_paused(c, True, "public.gold")
            wal = e.wal(c)
            start = e.now()
            s.enqueue(c, "ga", 2)
            for b, o in [("a", 0), ("b", 10000)]:
                tasks.append(pool.submit(ingest, box, stop, b, o))
            receipt = w.complete(c, 2)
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
    s.wait_gate(c, 108)
    cuts = e.checkpoint(c, "engine")
    query = w.QUERY
    for branch in ("a", "b"):
        table = f"stable_source_{branch}"
        oid, stable = c.execute(
            f"SELECT source_relid::text,source_stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid='{table}'::regclass"
        ).fetchone()
        cut = cuts[oid]["lsn"]
        query = query.replace(
            f"public.{table}",
            f"""(SELECT * FROM public.{table} t WHERE NOT EXISTS
          (SELECT FROM pgtrickle_changes.changes_{stable} b WHERE b.satz_id=t.satz_id AND b.lsn>'{cut}'::pg_lsn))""",
        )
    e.equal(c, load.identity_query(query), "SELECT * FROM ga.source")
    e.log(
        exact_insert_cut=cuts,
        rows=e.one(c, "SELECT count(*) FROM ga.source"),
        receipt=receipt,
    )
    s.direct.release(c, 108)
    s.set_paused(c, False, "public.gold")
    heads = life.source_heads(c)
    e.wait(
        lambda: all(
            life.wal_number(e.checkpoint(c, "engine")[k]["lsn"]) >= life.wal_number(v)
            for k, v in heads.items()
        )
    )
    e.wait(
        lambda: (
            e.one(c, "SELECT count(*) FROM silver")
            == e.one(c, "SELECT count(*) FROM ga.source")
            and e.one(c, "SELECT sum(n) FROM gold")
            == e.one(c, "SELECT count(*) FROM silver")
        )
    )
    load.verify(c, heads, "insert-drain")
    e.log(total_wal=e.wal(c) - initial)

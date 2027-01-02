"""Measure the native catch-up window before publication, with matched indexes."""

from concurrent.futures import ThreadPoolExecutor

import scheduled_wide as w
import wide_load as load
from repair_checks import gate
from resources import measured

e, s = w.e, w.s


def compare(path):
    small = w.mode[1:] == ["probe"]
    rows = 200 if small else 20000
    with measured(path, path, plans=True) as (box, c, _):
        w.setup(c, rows)
        # Native indexing clones the four reporting indexes from the anchor.
        for definition in e.INDEXES[1:]:
            c.execute(f"CREATE INDEX ON ga.engine {definition}")
        c.execute("VACUUM (ANALYZE)")
        w.quiet(c)
        for key in (103, 111):
            s.direct.lock(c, key)
        s.enqueue(c, "ga", 1)
        s.set_paused(c, False, "ga.engine")
        s.enable(c, True)
        gate(c, 103)
        if small:
            for branch in ("a", "b"):
                c.execute(f"UPDATE stable_source_{branch} SET ges_wert=ges_wert+1")
        else:
            with ThreadPoolExecutor(2) as pool:
                writers = [
                    pool.submit(load.writer, box, b, o)
                    for b, o in [("a", 0), ("b", 10000)]
                ]
                for task in writers:
                    task.result()
        heads = load.life.source_heads(c)
        s.direct.release(c, 103)
        gate(c, 111)
        timings = w.builds(c)
        e.log(path=path, builds=timings, db=e.size(c))
        assert len(timings) == 1 and timings[0][8:10] == (1, 400 if small else 11988), (
            timings
        )
        leaf, frontier = c.execute(
            "SELECT shadow_relid::regclass::text,shadow_frontier FROM pgtrickle.pgt_shadow_builds"
        ).fetchone()
        indexes = c.execute(
            "SELECT pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid=%s::regclass AND indisvalid",
            (leaf,),
        ).fetchall()
        e.log(indexes=indexes, heads=heads, frontier=frontier)
        assert len(indexes) == 5 and all(
            any(k in r[0] for r in indexes)
            for k in (
                "row_probe_v1",
                "satz_id",
                "fa_nr_src, erst_ae_dat",
                "kto_nr, satz_art",
                "ingested_at",
            )
        )
        assert sum("__pgt_si_" in r[0] for r in indexes) == (
            4 if path == "shadow" else 0
        )
        assert len(heads) == 2 and all(
            load.life.wal_number(frontier["sources"][k]["lsn"])
            >= load.life.wal_number(v)
            for k, v in heads.items()
        )
        fields = e.one(
            c,
            "SELECT string_agg(quote_ident(attname),',' ORDER BY attnum) FROM pg_attribute WHERE attrelid='ga.engine'::regclass AND attnum>0 AND NOT attisdropped AND attname NOT LIKE '__pgt_%'",
        )
        e.equal(
            c, load.identity_query(w.QUERY), f"SELECT __pgt_row_id,{fields} FROM {leaf}"
        )
        assert e.one(c, f"SELECT count(*) FROM {leaf}") == rows
        e.log(exact=True)
        if path == "direct" and not small:
            index_probe(c, leaf)
        # Stop at the same committed frontier without exercising either finalizer.
        s.enable(c, False)


def index_probe(c, leaf):
    # Same images into logged scratch heaps, outside the measured catch-up round.
    c.execute(
        f"CREATE TEMP TABLE sample AS SELECT * FROM {leaf} ORDER BY satz_id LIMIT 1000"
    )
    for count in (0, 5, 5, 0):
        c.execute(f"CREATE TABLE ga.index_probe (LIKE {leaf})")
        for definition in e.INDEXES[:count]:
            c.execute(f"CREATE INDEX ON ga.index_probe {definition}")
        plan = e.one(
            c,
            "EXPLAIN (ANALYZE,BUFFERS,WAL,FORMAT JSON) INSERT INTO ga.index_probe SELECT * FROM sample",
        )[0]
        assert e.one(c, "SELECT count(*) FROM ga.index_probe") == 1000
        e.log(
            index_count=count, ms=plan["Execution Time"], wal=plan["Plan"]["WAL Bytes"]
        )
        c.execute("DROP TABLE ga.index_probe")


if __name__ == "__main__":
    compare(w.mode[0])

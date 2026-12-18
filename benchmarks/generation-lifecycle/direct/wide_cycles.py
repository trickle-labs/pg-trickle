"""Check retained readers, consumer cuts, slot limits and recovery."""

import wide_load as load
from repair_checks import stream

w, e, s, life = load.w, load.e, load.s, load.life


def caught(c, cut, name):
    sources = e.checkpoint(c, name)
    return len(sources) == 1 and next(iter(sources.values()))["lsn"] == cut


def settle(c, heads, label, start):
    cut = life.boundary(c)
    assert cut != "0/0"
    for name in ("silver", "gold"):
        e.wait(lambda name=name: caught(c, cut, name))
        e.log(cycle=label, consumer=name, cut=cut, elapsed_ms=e.ms(start))
    load.verify(c, heads, label)


def cycles(box, c, old, heads, receipt, initial):
    e.buffer = "pgtrickle_changes.changes_pgt_" + str(
        e.one(
            c, "SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='engine'"
        )
    )
    original = s.history_count(c, "ga", "DIFFERENTIAL")
    assert original == 0
    start = e.now()
    s.set_paused(c, False, "public.gold")
    settle(c, heads, 2, start)
    assert s.history_count(c, "ga", "DIFFERENTIAL") == original
    with e.connect(box) as reader:
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        assert e.one(reader, "SELECT count(*) FROM ga.source") == 20000
        old.execute("COMMIT")
        e.wait(lambda: e.one(c, "SELECT pg_relation_size('ga.w1')=0"))
        for cycle in range(1, 6):
            before = s.history_count(c, "ga", "DIFFERENTIAL")
            watermark = e.one(
                c, "SELECT max(refresh_id) FROM pgtrickle.pgt_refresh_history"
            )
            prior = life.boundary(c)
            with c.transaction():
                for branch, key in [("a", 1), ("b", 10001)]:
                    c.execute(
                        f"UPDATE stable_source_{branch} SET ges_wert=ges_wert+1 WHERE satz_id={key}"
                    )
                heads = life.source_heads(c)
            start = e.now()
            e.wait(
                lambda before=before: s.history_count(c, "ga", "DIFFERENTIAL") > before
            )
            e.log(cycle=cycle, parent_ms=e.ms(start))
            signed = c.execute(
                f"""SELECT action,count(*) FROM {e.buffer} WHERE lsn>'{prior}'::pg_lsn GROUP BY action ORDER BY action"""
            ).fetchall()
            e.log(cycle=cycle, signed=signed)
            assert signed == [("D", 2), ("I", 2)], signed
            settle(c, heads, f"diff-{cycle}", start)
            assert s.history_count(c, "ga", "DIFFERENTIAL") == before + 1
            history = c.execute(f"""SELECT pgt_name,action,was_full_fallback FROM pgtrickle.pgt_refresh_history h
              JOIN pgtrickle.pgt_stream_tables USING(pgt_id)
              WHERE refresh_id>{watermark} AND h.status='COMPLETED' AND action IN ('FULL','DIFFERENTIAL')
              AND pgt_name IN ('engine','silver','gold') ORDER BY 1""").fetchall()
            e.log(cycle=cycle, history=history)
            assert history == [
                (n, "DIFFERENTIAL", False) for n in ("engine", "gold", "silver")
            ], history
            assert (
                s.receipt(c, "ga", 2) == receipt
                and s.history_count(c, "ga", "FULL") == 2
            )
        stream(box, c, reader)
    s.checkpoint(c)
    assert not s.inventory(c, "operational")
    e.log(
        wal=e.wal(c) - initial,
        builds=w.builds(c),
        receipts=[s.receipt(c, "ga", i) for i in range(1, 4)],
    )


def focused(box, c, heads, initial):
    load.verify(c, heads, "bootstrap")
    with e.connect(box) as old:
        old.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        assert e.one(old, "SELECT count(*) FROM ga.source") == 20000
        s.set_paused(c, True, "public.gold")
        with c.transaction():
            s.enqueue(c, "ga", 2)
            for branch, key in [("a", 1), ("b", 10001)]:
                c.execute(
                    f"UPDATE stable_source_{branch} SET ges_wert=ges_wert+1 WHERE satz_id={key}"
                )
            heads = life.source_heads(c)
        receipt = w.complete(c, 2)
        cycles(box, c, old, heads, receipt, initial)

"""Focused fault and liveness checks on the 61-column, 200-row fixture."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import scheduled_wide as w
import wide_load as load
from resources import measured, restart

e, s = w.e, w.s


def gate(c, phase):
    def ready():
        failures = c.execute(
            "SELECT job_id,status,outcome_detail FROM pgtrickle.pgt_scheduler_jobs WHERE status='RETRYABLE_FAILED' AND outcome_detail IS NOT NULL ORDER BY job_id DESC LIMIT 1"
        ).fetchall()
        assert not failures, failures
        return e.one(
            c,
            f"SELECT EXISTS(SELECT FROM pg_locks WHERE classid=7701 AND objid={phase} AND NOT granted)",
        )

    e.wait(ready)


def start(c):
    w.setup(c, 200)
    s.enqueue(c, "ga", 1)
    s.set_paused(c, False, "ga.engine")


def drift():
    with measured("drift") as (_, c, _):
        start(c)
        s.direct.lock(c, 110)
        s.enable(c, True)
        gate(c, 110)
        c.execute("UPDATE ga.intent SET anchor='ga.root'::regclass")
        s.direct.release(c, 110)

        def rejected():
            rows = c.execute("""SELECT job_id,status,outcome_detail FROM pgtrickle.pgt_scheduler_jobs
                WHERE root_pgt_id=(SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='engine')
                  AND status='RETRYABLE_FAILED' ORDER BY job_id""").fetchall()
            if not rows:
                return False
            e.log(refused=rows)
            assert "allocation ownership changed" in rows[0][2]
            return len(rows) > 1 and "allocation intent changed" in rows[1][2]

        e.wait(rejected)
        s.enable(c, False)
        assert s.receipt(c, "ga", 1) == (None, None, None) and not w.builds(c)
        assert e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 0
        assert e.one(c, "SELECT charge FROM ga.intent") == 768 * 1024**2
        s.checkpoint(c)
        assert not s.inventory(c, "changed_anchor")


def allocation():
    with measured("registered", restarts=True) as (box, c, _):
        start(c)
        initial = e.state(c, "engine")
        intent = None
        for phase in (110, 110, 103, 103):
            s.direct.lock(c, phase)
            s.enable(c, True)
            gate(c, phase)
            if phase == 110:
                before = c.execute(
                    "SELECT request,anchor,root,charge,build FROM ga.intent"
                ).fetchone()
                assert (
                    before
                    and before[3] == 768 * 1024**2
                    and (intent is None or intent == before)
                )
                intent = before
                assert e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 0
            else:
                before = c.execute(
                    "SELECT build_id,leaf,marker,charge FROM ga.slots WHERE g>0"
                ).fetchone()
                assert before and before[3] == 768 * 1024**2
                assert e.one(c, "SELECT count(*) FROM ga.intent") == 0
            e.log(gate=phase, before=before, db=e.size(c))
            c = restart(box, c)
            assert e.state(c, "engine") == initial and s.marker(c, "ga") == 0
            assert s.receipt(c, "ga", 1) == (None, None, None)
            s.checkpoint(c)
            assert not s.inventory(c, f"restart-{phase}")
            if phase == 110:
                assert (
                    c.execute(
                        "SELECT request,anchor,root,charge,build FROM ga.intent"
                    ).fetchone()
                    == intent
                )
            else:
                assert (
                    c.execute(
                        "SELECT build_id,leaf,marker,charge FROM ga.slots WHERE g>0"
                    ).fetchone()
                    == before
                )
        s.enable(c, True)
        result = s.complete(c, "ga", 1)
        rows = w.builds(c)
        assert [r[1] for r in rows] == ["ABORTED", "ABORTED", "COMPLETED"], rows
        assert rows[0][0] == intent[-1]
        assert e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 1
        assert e.one(c, "SELECT count(*) FROM ga.intent") == 0
        assert (
            e.one(
                c,
                "SELECT count(*) FROM pgtrickle.pgt_shadow_builds b JOIN pg_class r ON r.oid=b.shadow_relid WHERE b.state='ABORTED'",
            )
            == 0
        )
        e.equal(c, load.identity_query(w.QUERY), "SELECT * FROM ga.source")
        s.checkpoint(c)
        assert not s.inventory(c, "registered_recovered")
        e.log(receipt=result, builds=rows)
        c.close()


def stream(box, c, reader):
    """Keep a FULL pending while native differentials publish behind an old reader."""
    prior = e.one(reader, "SELECT ges_wert FROM ga.source WHERE satz_id=1")
    current = e.one(c, "SELECT ges_wert FROM ga.source WHERE satz_id=1")
    heads = {}
    e.log(
        held=reader.info.backend_pid,
        locks=c.execute(
            "SELECT pid,mode,granted FROM pg_locks WHERE relation='ga.generations'::regclass"
        ).fetchall(),
    )
    s.enqueue(c, "ga", 3)
    before = s.history_count(c, "ga", "DIFFERENTIAL")
    start = e.now()
    stop = Event()

    def writes(branch, key, cadence=0.5):
        with e.connect(box) as writer:
            table = f"stable_source_{branch}"
            oid = e.one(writer, f"SELECT '{table}'::regclass::oid::text")
            for i in range(60):
                if stop.is_set():
                    return i
                t = e.now()
                with writer.transaction():
                    load.writer_lock(writer, table)
                    writer.execute(
                        f"UPDATE stable_source_{branch} SET ges_wert=ges_wert+1 WHERE satz_id={key}"
                    )
                    writer.execute(
                        f"DELETE FROM stable_source_{branch} WHERE satz_id={key + 1}"
                    )
                    writer.execute(f"""INSERT INTO stable_source_{branch} SELECT fa_nr_src,{key + 1},erst_ae_dat,satz_art,kto_nr,stat_menge,ges_wert,konto_roh,ingested_at,
                        {",".join(f"payload_{j:03}" for j in range(1, 53))} FROM stable_source_{branch} WHERE satz_id={key}""")
                    if i % 5 == 0:
                        writer.execute("UPDATE ordinary_src SET amount=amount+1")
                    heads[oid] = load.life.source_heads(writer)[oid]
                e.log(
                    t=e.now(),
                    ms=e.ms(t),
                    pid=writer.info.backend_pid,
                    batch=i,
                    branch=branch,
                )
                stop.wait(cadence)
            raise TimeoutError("writer budget exhausted")

    original = e.one(c, "SELECT amount FROM ordinary")
    with ThreadPoolExecutor(2) as pool:
        writers = [pool.submit(writes, b, k) for b, k in [("a", 1), ("b", 10001)]]
        try:

            def advanced():
                for f in writers:
                    if f.done():
                        f.result()
                assert (
                    s.marker(c, "ga") == 2
                    and e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 2
                )
                return (
                    s.history_count(c, "ga", "DIFFERENTIAL") >= before + 3
                    and e.one(c, "SELECT amount FROM ordinary") > original
                    and e.one(c, "SELECT ges_wert FROM silver WHERE satz_id=1")
                    > current
                )

            e.wait(advanced)
        finally:
            stop.set()
        totals = [f.result() for f in writers]
    e.log(
        writes=totals,
        elapsed=e.ms(start),
        ordinary=e.one(c, "SELECT amount FROM ordinary"),
        previous=original,
    )

    def drained():
        target = e.one(c, "SELECT ges_wert FROM stable_source_a WHERE satz_id=1")
        e.wait(
            lambda: (
                e.one(c, "SELECT ges_wert FROM silver WHERE satz_id=1") == target
                and e.one(c, "SELECT ges_wert FROM silver WHERE satz_id=10001")
                == e.one(c, "SELECT ges_wert FROM stable_source_b WHERE satz_id=10001")
                and e.checkpoint(c, "gold")["pgt_1"]["lsn"]
                == e.checkpoint(c, "silver")["pgt_1"]["lsn"]
            )
        )

    drained()
    assert (
        e.one(c, "SELECT ges_wert FROM stable_source_a WHERE satz_id=1")
        == current + totals[0]
    )
    e.log(drain_ms=e.ms(start), heads=heads)
    load.verify(c, heads, "retained")
    assert e.one(reader, "SELECT ges_wert FROM ga.source WHERE satz_id=1") == prior
    assert (
        s.receipt(c, "ga", 3) == (None, None, None)
        and s.history_count(c, "ga", "FULL") == 2
    )
    e.log(
        reader=reader.info.backend_pid,
        diffs=s.history_count(c, "ga", "DIFFERENTIAL") - before,
        slots=c.execute("SELECT g,charge,leaf FROM ga.slots").fetchall(),
    )
    reader.execute("COMMIT")
    release = e.now()
    stop.clear()
    with ThreadPoolExecutor(3) as pool:
        observer = pool.submit(load.observe, box, stop)
        writers = [pool.submit(writes, b, k, 2) for b, k in [("a", 1), ("b", 10001)]]
        try:
            w.complete(c, 3)
        finally:
            stop.set()
        observer.result()
        e.log(full_writes=[f.result() for f in writers])
    e.log(request3_ms=e.ms(release), builds=w.builds(c))
    drained()
    e.log(request3_drained_ms=e.ms(release))
    e.wait(lambda: e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 1)
    e.log(released_ms=e.ms(release), generation=s.marker(c, "ga"))
    load.verify(c, heads, "reclaimed")
    assert s.history_count(c, "ga", "FULL") == 3 and s.receipt(c, "ga", 3)[
        2
    ] == s.marker(c, "ga")
    assert e.one(c, "SELECT count(*) FROM ga.intent") == 0


def retirement():
    with measured("retirement") as (box, c, _):
        start(c)
        s.enable(c, True)
        w.complete(c, 1)
        for name, query in [("silver", w.SILVER), ("gold", w.GOLD)]:
            s.create_scheduled(c, "public." + name, query, "DIFFERENTIAL")
        with e.connect(box) as old, e.connect(box) as reader:
            old.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            assert e.one(old, "SELECT ga.selected()") == 1
            s.enqueue(c, "ga", 2)
            c.execute("UPDATE stable_source_a SET ges_wert=ges_wert+1 WHERE satz_id=1")
            w.complete(c, 2)
            reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            assert e.one(reader, "SELECT count(*) FROM ga.source") == 200
            assert e.one(old, "SELECT ga.selected()") == 1
            old.execute("COMMIT")
            e.wait(lambda: e.one(c, "SELECT pg_relation_size('ga.w1')=0"))
            stream(box, c, reader)
            s.checkpoint(c)
            assert not s.inventory(c, "retired")
        assert b"55P03" in box.get_wrapped_container().logs()


if __name__ == "__main__":
    {"drift": drift, "allocation": allocation, "retirement": retirement}[w.mode[0]]()

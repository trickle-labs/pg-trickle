"""Check retained readers, consumer cuts, slot limits and recovery."""

import time

from recovery_probe import checkpoint, inventory

import wide_load as load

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
            mark = e.one(c, "SELECT max(job_id) FROM pgtrickle.pgt_scheduler_jobs")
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
            if cycle == 1:
                e.wait(
                    lambda mark=mark: e.one(
                        c,
                        f"SELECT count(*)>=2 FROM pgtrickle.pgt_scheduler_jobs WHERE job_id>{mark} AND root_pgt_id=(SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='engine') AND outcome_detail LIKE '%retirement deferred%'",
                    )
                )
                time.sleep(4)
                assert s.history_count(c, "ga", "DIFFERENTIAL") == before
                e.log(
                    held_ms=e.ms(start),
                    locks=c.execute(
                        "SELECT pid,mode,granted FROM pg_locks WHERE relation='ga.generations'::regclass"
                    ).fetchall(),
                    jobs=c.execute(
                        "SELECT job_id,worker_pid,status FROM pgtrickle.pgt_scheduler_jobs WHERE outcome_detail LIKE '%retirement deferred%'"
                    ).fetchall(),
                )
                reader.execute("COMMIT")
            released = e.now()
            e.wait(
                lambda before=before: s.history_count(c, "ga", "DIFFERENTIAL") > before
            )
            e.log(cycle=cycle, parent_ms=e.ms(start), after_release_ms=e.ms(released))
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
    e.log(wal=e.wal(c) - initial, builds=w.builds(c))
    recovery(box, c)


def recovery(box, c):
    with e.connect(box) as old:
        old.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        generation = e.one(old, "SELECT ga.selected()")
        s.enqueue(c, "ga", 3)
        c.execute("UPDATE stable_source_a SET ges_wert=ges_wert+1 WHERE satz_id=1")
        w.complete(c, 3)
        assert e.one(old, "SELECT ga.selected()") == generation
        s.enqueue(c, "ga", 4)
        c.execute("UPDATE stable_source_b SET ges_wert=ges_wert+1 WHERE satz_id=10001")
        e.wait(
            lambda: e.one(
                c,
                "SELECT EXISTS(SELECT FROM pgtrickle.pgt_scheduler_jobs WHERE outcome_detail LIKE '%generation capacity%')",
            )
        )
        assert s.receipt(c, "ga", 4) == (None, None, None)
        assert e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 2
        assert e.one(c, f"SELECT pg_relation_size('ga.w{generation}')") > 0
        s.direct.lock(c, 103)
        e.log(capacity=True, retained=generation, db=e.size(c))
        old.execute("COMMIT")
    s.wait_gate(c, 103)
    build, leaf, marker = c.execute(
        "SELECT build_id,leaf,marker FROM ga.slots WHERE request_id=4 AND charge>0"
    ).fetchone()
    heads = life.source_heads(c)
    before = e.state(c, "engine")
    assert not inventory(c, "registered_build")
    e.log(crash_build=build, leaf=leaf, marker=marker, builds=w.builds(c))
    with s.restart_disabled(box, c) as restarted:
        assert e.state(restarted, "engine") == before
        assert s.receipt(restarted, "ga", 4) == (None, None, None)
        s.direct.lock(restarted, 108)
        s.enable(restarted, True)
        s.wait_gate(restarted, 108)
        after = s.complete(restarted, "ga", 4)
        assert after[0] != build and s.history_count(restarted, "ga", "FULL") == 4
        assert e.one(
            restarted,
            f"SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id={build}",
        ) in ("ABORTED", "FAILED")
        assert not e.one(
            restarted, f"SELECT EXISTS(SELECT FROM ga.slots WHERE build_id={build})"
        )
        assert not e.one(
            restarted,
            f"SELECT EXISTS(SELECT FROM pg_class WHERE oid IN ({leaf},{marker}))",
        )
        checkpoint(restarted)
        assert not inventory(restarted, "registered_recovery")
        e.log(recovered=after, builds=w.builds(restarted))
        status = f"SELECT status FROM {s.JOBS} WHERE job_id={after[1]}"
        assert e.one(restarted, status) == "RUNNING"
        committed = e.state(restarted, "engine")
        with s.restart_disabled(box, restarted) as final:
            assert e.state(final, "engine") == committed
            assert s.receipt(final, "ga", 4) == after
            s.enable(final, True)
            e.wait(lambda: e.one(final, status) == "SUCCEEDED")
            e.wait(lambda: e.one(final, "SELECT count(*) FROM ga.slots WHERE g>0") == 1)
            assert s.history_count(final, "ga", "FULL") == 4
            assert s.receipt(final, "ga", 4) == after
            assert e.one(final, "SELECT count(*) FROM ga.engine") == 0
            e.log(
                reconciled=after,
                slots=final.execute("SELECT g,leaf,charge FROM ga.slots").fetchall(),
            )
            checkpoint(final)
            assert not inventory(final, "after_ack")
            load.verify(final, heads, "after_ack")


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

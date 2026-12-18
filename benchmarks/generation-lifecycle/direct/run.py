"""Exercise the installed direct-generation test image."""

import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import experiment as e
from recovery_probe import checkpoint, inventory

BUILDS = "pgtrickle.pgt_shadow_builds"
DUPLICATE = sys.argv[2:] == ["--duplicate"]


def setup(c):
    e.setup(c)
    f = e.fields
    c.execute(f"""
        INSERT INTO slots(g,charge,leaf) VALUES(0,0,'engine'::regclass);
        INSERT INTO root VALUES(true,0);
        CREATE TABLE w0 AS SELECT 1 AS pin;
        UPDATE slots SET marker='w0'::regclass WHERE g=0;
        CREATE VIEW direct_visible AS
            SELECT __pgt_row_id,{f},tableoid AS origin_oid,ctid AS origin_tid FROM engine
             WHERE (SELECT g FROM root)=0
            UNION ALL
            SELECT __pgt_row_id,{f},tableoid,ctid FROM generations
             WHERE g=(SELECT g FROM root);
        CREATE OR REPLACE VIEW live AS SELECT {f} FROM direct_visible;
        CREATE TABLE direct_metrics(g bigint PRIMARY KEY,pointer_us bigint);
        CREATE FUNCTION index_gate(bigint) RETURNS bigint LANGUAGE plpgsql IMMUTABLE AS
          $$ BEGIN PERFORM pg_advisory_xact_lock(7701,105); RETURN $1; END $$;
    """)


def lock(c, phase):
    c.execute(f"SELECT pg_advisory_lock(7701,{phase})")


def release(c, phase):
    assert e.one(c, f"SELECT pg_advisory_unlock(7701,{phase})")


def waiting(c, phase):
    if phase == 104:
        e.wait(
            lambda: e.one(
                c,
                """SELECT EXISTS(SELECT FROM pg_stat_activity
            WHERE application_name='pg_trickle_direct_index_wait')""",
            )
        )
        return
    e.wait(
        lambda: e.one(
            c,
            f"SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND classid=7701 AND objid={phase} AND NOT granted)",
        )
    )


def admit(c):
    checkpoint(c)
    assert not inventory(c, "before_admission")
    with c.transaction():
        c.execute("LOCK TABLE slots IN SHARE ROW EXCLUSIVE MODE")
        assert e.one(c, "SELECT count(*) FROM slots WHERE g<>0") < 2
        assert e.size(c) + e.RESERVE < e.CAP
        g = e.one(c, f"SELECT coalesce(max(generation),0)+1 FROM {BUILDS}")
        c.execute(f"INSERT INTO slots(g,charge) VALUES({g},{e.RESERVE})")
        c.execute(f"CREATE TABLE w{g} AS SELECT 1 AS pin")
        c.execute(f"UPDATE slots SET marker='w{g}'::regclass WHERE g={g}")
    return g


def start(c):
    g = admit(c)
    b = e.one(c, "SELECT pgtrickle.start_shadow_full_refresh('engine')")
    leaf = e.one(c, f"SELECT shadow_table_name FROM {BUILDS} WHERE build_id={b}")
    assert leaf == f"__pgt_shadow_1_{g}", leaf
    c.execute(f"UPDATE slots SET leaf='{leaf}'::regclass WHERE g={g}")
    return b, g, leaf


def indexes(c, leaf, g):
    t = e.now()
    for spec in e.INDEXES:
        c.execute(f"CREATE INDEX CONCURRENTLY ON {leaf} {spec}")
    elapsed = e.ms(t)
    # A constant fast default supplies the key without rewriting the heap.
    c.execute(
        f"ALTER TABLE {leaf} ADD COLUMN g int NOT NULL DEFAULT {g}, ADD CHECK(g={g})"
    )
    assert e.size(c) < e.CAP
    return elapsed


def recover(box, c, before, build, g):
    c = e.restart(box, c)
    assert e.snapshot(c) == before
    active = e.one(c, "SELECT g FROM root")
    assert active != g
    e.wait(
        lambda: (
            e.one(c, f"SELECT state FROM {BUILDS} WHERE build_id={build}")
            in ("ABORTED", "FAILED")
        )
    )
    assert e.one(
        c,
        f"SELECT NOT EXISTS(SELECT FROM pg_class WHERE oid=(SELECT leaf FROM slots WHERE g={g}))",
    )
    with c.transaction():
        assert e.one(c, f"SELECT marker='w{g}'::regclass FROM slots WHERE g={g}")
        c.execute(f"DROP TABLE w{g} RESTRICT")
        c.execute(f"DELETE FROM slots WHERE g={g}")
    checkpoint(c)
    assert not inventory(c, "after_recovery")
    return c


def faults(box, c):
    before = e.snapshot(c)
    lock(c, 103)
    build, g, _ = start(c)
    waiting(c, 103)
    c = recover(box, c, before, build, g)
    e.log(recovered="bulk_before_commit")

    lock(c, 104)
    lock(c, 105)
    build, g, leaf = start(c)
    waiting(c, 104)
    with e.connect(box) as idx, ThreadPoolExecutor(1) as pool:
        result = pool.submit(
            idx.execute, f"CREATE INDEX CONCURRENTLY ON {leaf} (index_gate(satz_id))"
        )
        waiting(c, 105)
        try:
            c = recover(box, c, before, build, g)
        finally:
            assert result.exception() is not None
    e.log(recovered="index_build")

    c.execute(
        "UPDATE stable_source_a SET payload_001='aborted-publication' WHERE satz_id=1"
    )
    lock(c, 104)
    lock(c, 107)
    build, g, leaf = start(c)
    waiting(c, 104)
    indexes(c, leaf, g)
    release(c, 104)
    waiting(c, 107)
    c = recover(box, c, before, build, g)
    e.log(recovered="publication_before_commit")
    return c


def publish(box, c, epoch, before_cutover=lambda: None, mutate=e.mutate):
    before = e.wal(c)
    start_time = e.now()
    engine = c.execute(
        "SELECT 'engine'::regclass::oid,pg_relation_filenode('engine')"
    ).fetchone()
    original = e.snapshot(c)
    lock(c, 103)
    lock(c, 104)
    lock(c, 107)
    build, g, leaf = start(c)
    waiting(c, 103)
    # This mutation commits while the build still owns the imported snapshot.
    with e.connect(box) as w:
        t = e.now()
        mutate(w, epoch)
        if DUPLICATE and epoch == 1:
            for branch in ("a", "b"):
                w.execute(
                    f"UPDATE stable_source_{branch} SET payload_001='duplicate-updated' WHERE satz_id=3"
                )
        writer_ms = e.ms(t)
    release(c, 103)
    waiting(c, 104)
    heap = e.one(c, f"SELECT pg_relation_filenode('{leaf}')")
    index_ms = indexes(c, leaf, g)
    assert heap == e.one(c, f"SELECT pg_relation_filenode('{leaf}')")
    before_cutover()
    release(c, 104)
    waiting(c, 107)
    assert e.snapshot(c) == original
    with e.connect(box) as writer:
        t = e.now()
        with writer.transaction():
            writer.execute(
                "LOCK TABLE stable_source_a,stable_source_b IN ROW EXCLUSIVE MODE NOWAIT"
            )
        cutover_writer_lock_ms = e.ms(t)
    release(c, 107)

    def completed():
        state, error = c.execute(
            f"SELECT state,error_detail FROM {BUILDS} WHERE build_id={build}"
        ).fetchone()
        assert state not in ("FAILED", "ABORTED"), error
        return state == "COMPLETED"

    e.wait(completed)
    assert e.one(c, "SELECT g FROM root") == g
    assert heap == e.one(c, f"SELECT pg_relation_filenode('{leaf}')")
    assert (
        engine
        == c.execute(
            "SELECT 'engine'::regclass::oid,pg_relation_filenode('engine')"
        ).fetchone()
    )
    e.log(
        generation=g,
        writer_ms=writer_ms,
        cutover_writer_lock_ms=cutover_writer_lock_ms,
        total_ms=e.ms(start_time),
        index_ms=index_ms,
        pointer_us=e.one(c, f"SELECT pointer_us FROM direct_metrics WHERE g={g}"),
        wal_bytes=e.wal(c) - before,
        db_bytes=e.size(c),
        leaf_bytes=e.one(c, f"SELECT pg_total_relation_size('{leaf}')"),
        stages=c.execute(
            f"SELECT snapshot_hold_ms,bulk_build_ms,catchup_total_ms,diff_stage_ms,pin_frontier::text FROM {BUILDS} WHERE build_id={build}"
        ).fetchone(),
    )
    return g, leaf


def verify(c, old_g, new_g, child_b=True):
    e.equal(c, f"SELECT * FROM ({e.QUERY}) s", "SELECT * FROM live")
    fields = f"__pgt_row_id,{e.fields}"
    old = f"SELECT {fields} FROM " + (
        "engine" if old_g == 0 else f"generations WHERE g={old_g}"
    )
    new = f"SELECT {fields} FROM generations WHERE g={new_g}"
    cutoff = e.one(c, f"SELECT max(lsn)::text FROM {e.buffer}")
    for action, lhs, rhs in (("D", old, new), ("I", new, old)):
        e.equal(
            c,
            f"SELECT record_send(x) FROM ({lhs}) x EXCEPT ALL SELECT record_send(y) FROM ({rhs}) y",
            f"SELECT record_send(s) FROM (SELECT {fields} FROM {e.buffer} WHERE action='{action}' AND lsn='{cutoff}') s",
        )
    for child in ("gold_a", "gold_b") if child_b else ("gold_a",):
        e.refresh(c, child)
        e.check_child(c, child)
        assert next(iter(e.checkpoint(c, child).values()))["lsn"] == cutoff


def retire(c, g, leaf):
    assert e.one(c, "SELECT g FROM root") != g

    def reclaimed():
        c.execute(f"VACUUM (TRUNCATE ON) w{g}")
        return e.one(c, f"SELECT pg_relation_size('w{g}')") == 0

    # VACUUM can defer truncation after a reader exits while another snapshot
    # or relation lock is still active. Retry the proof before detaching.
    e.wait(reclaimed)
    c.execute(f"ALTER TABLE generations DETACH PARTITION {leaf} CONCURRENTLY")

    def drop(worker):
        worker.execute(f"LOCK TABLE {leaf},w{g} IN ACCESS EXCLUSIVE MODE NOWAIT")
        assert e.one(
            worker,
            f"SELECT leaf='{leaf}'::regclass AND marker='w{g}'::regclass FROM slots WHERE g={g}",
        )
        worker.execute(f"DROP TABLE {leaf},w{g} RESTRICT")
        worker.execute(f"DELETE FROM slots WHERE g={g}")

    return drop


def main():
    e.IMAGE = "pg_trickle_e2e:generation-direct"
    if DUPLICATE:
        e.SETUP += "\nINSERT INTO stable_source_b SELECT * FROM stable_source_a WHERE satz_id=3;"
        e.log(duplicate_fixture=True)
    with e.box_for_run() as box:
        try:
            exercise(box)
        except Exception:
            print(
                box.get_wrapped_container().logs(tail=45).decode(errors="replace"),
                file=sys.stderr,
            )
            raise


def exercise(box):
    c = e.connect(box)
    setup(c)
    c = faults(box, c)
    with (
        e.connect(box) as rr,
        e.connect(box) as late,
        e.connect(box) as r,
        ThreadPoolExecutor(1) as pool,
    ):
        old = e.one(c, "SELECT payload_001 FROM report WHERE satz_id=1")

        def retain():
            for session in (rr, late):
                session.execute("SET ROLE reporter")
                session.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
                session.execute("SELECT pg_current_snapshot()")
            assert e.one(rr, "SELECT payload_001 FROM report WHERE satz_id=1") == old

        done = threading.Event()
        samples = []
        reader = pool.submit(e.reader, r, done, samples, old, True)
        e.wait(lambda: samples or reader.done())
        try:
            first, leaf = publish(box, c, 0, retain)
            e.wait(lambda: reader.done() or samples[-1][2])
            assert e.one(rr, "SELECT payload_001 FROM report WHERE satz_id=1") == old
            assert e.one(late, "SELECT payload_001 FROM report WHERE satz_id=1") == old
        finally:
            done.set()
            reader.result()
        assert samples[0][2] is False and samples[-1][2] is True
        e.log(prepared=e.latency([d for _, d, _ in samples]))
    paused = e.state(c, "gold_b")
    verify(c, 0, first, False)
    assert e.state(c, "gold_b") == paused
    with e.connect(box) as pinned:

        def retain_first():
            pinned.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            assert (
                e.one(pinned, "SELECT payload_001 FROM report WHERE satz_id=1")
                == "revision-0"
            )

        second, _ = publish(box, c, 1, retain_first)
        assert (
            e.one(pinned, "SELECT payload_001 FROM report WHERE satz_id=1")
            == "revision-0"
        )
        c.execute(f"VACUUM (TRUNCATE ON) w{first}")
        assert e.one(c, f"SELECT pg_relation_size('w{first}')") > 0
        pinned.execute("COMMIT")
    verify(c, first, second)
    if DUPLICATE:
        for rel in ("live", "gold_a", "gold_b"):
            assert (
                e.one(
                    c,
                    f"SELECT count(*) FROM {rel} WHERE satz_id=3 AND payload_001='duplicate-updated'",
                )
                == 2
            )
    drop = retire(c, first, leaf)
    state = e.snapshot(c)
    c = e.interrupt(box, c, drop, True)
    assert e.snapshot(c) == state
    with c.transaction():
        drop(c)
    checkpoint(c)
    assert not inventory(c, "after_retirement")
    e.log(recovered="retirement_before_commit")
    admit(c)
    e.log(passed=True)
    c.close()


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] not in (
        ["small"],
        ["wide"],
        ["small", "--duplicate"],
    ):
        raise RuntimeError("use small or wide with assertions enabled")
    main()

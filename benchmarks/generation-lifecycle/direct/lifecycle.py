"""Run the generation-backed manual FULL and DIFFERENTIAL lifecycle."""

import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg
import run as direct

import experiment as e
from recovery_probe import checkpoint, inventory


def anchor(c):
    assert e.one(c, "SELECT count(*) FROM engine") == 0
    return c.execute(
        """SELECT oid,pg_relation_filenode(oid),pg_total_relation_size(oid),
                  (SELECT count(*) FROM pg_index WHERE indrelid=pg_class.oid)
           FROM pg_class WHERE oid='engine'::regclass"""
    ).fetchone()


def setup(c):
    # Initialize the actual engine and both actual children against empty sources.
    statements = [sql.strip() for sql in e.SETUP.split(";") if sql.strip()]
    e.SETUP = ";".join(sql for sql in statements if sql.startswith("CREATE TABLE"))
    direct.setup(c)
    physical = anchor(c)
    assert physical[3] == 1
    for sql in statements:
        if not sql.startswith("CREATE TABLE"):
            c.execute(sql)
    if not e.WIDE:
        c.execute(
            "INSERT INTO stable_source_b SELECT * FROM stable_source_a WHERE satz_id=3"
        )
    return physical


def mutate(c, n):
    old = 4 if n == 1 else e.N + 100 + n - 1
    new = e.N + 100 + n
    with c.transaction():
        assert (
            c.execute(f"DELETE FROM stable_source_a WHERE satz_id={old}").rowcount == 1
        )
        cols = e.one(
            c,
            """SELECT string_agg(quote_ident(attname), ',' ORDER BY attnum)
                FROM pg_attribute WHERE attrelid='stable_source_a'::regclass AND attnum>0
                AND NOT attisdropped AND attname<>'satz_id'""",
        )
        assert (
            c.execute(
                f"INSERT INTO stable_source_a(satz_id,{cols}) SELECT {new},{cols} FROM stable_source_a WHERE satz_id=3"
            ).rowcount
            == 1
        )
        c.execute(
            "UPDATE stable_source_a SET payload_001=%s WHERE satz_id=1", (f"diff-{n}",)
        )
        c.execute(
            f"UPDATE stable_source_b SET payload_001=%s WHERE satz_id={e.N}",
            (f"right-diff-{n}",),
        )
        if not e.WIDE:
            for branch in ("a", "b"):
                assert (
                    c.execute(
                        f"UPDATE stable_source_{branch} SET payload_001=%s WHERE satz_id=3",
                        (f"duplicate-{n}",),
                    ).rowcount
                    == 1
                )
    return f"1,3,{old},{new},{e.N}"


def exact_snapshot(c, keys):
    return c.execute(
        f"""SELECT record_send(s) FROM (SELECT __pgt_row_id,{e.fields}
               FROM direct_visible WHERE satz_id IN ({keys})) s ORDER BY 1"""
    ).fetchall()


def signed(c, old, new, previous):
    from collections import Counter

    expected = {
        a: Counter(v) - Counter(w) for a, v, w in (("D", old, new), ("I", new, old))
    }
    actual = {a: Counter() for a in expected}
    rows = c.execute(
        f"""SELECT action,record_send(s)
        FROM {e.buffer} b CROSS JOIN LATERAL
             (SELECT b.__pgt_row_id,{",".join(f"b.{col}" for col in e.fields.split(","))}) s
        WHERE b.lsn>%s::pg_lsn AND b.action IN ('D','I')""",
        (previous,),
    )
    for action, image in rows:
        actual[action][(image,)] += 1
    assert expected == actual, {
        a: (sum(expected[a].values()), sum(actual[a].values())) for a in expected
    }
    return {a: sum(items.values()) for a, items in actual.items()}


def boundary(c):
    return e.one(c, f"SELECT coalesce(max(lsn),'0/0')::text FROM {e.buffer}")


def validate_children(c, cycle, paused=False):
    cut = boundary(c)
    for child in ("gold_a", "gold_b"):
        if child == "gold_b" and paused:
            continue
        wal = e.wal(c)
        started = e.now()
        e.refresh(c, child)
        elapsed = e.ms(started)
        e.check_child(c, child)
        assert next(iter(e.checkpoint(c, child).values()))["lsn"] == cut
        e.log(child=child, cycle=cycle, ms=elapsed, wal_bytes=e.wal(c) - wal)


def guarded_failures(c):
    before = e.snapshot(c)
    for sql, message in (
        ("SET LOCAL pg_trickle.force_full_refresh=on", "locked FULL is disabled"),
        (
            "UPDATE slots SET leaf='engine'::regclass WHERE g=(SELECT g FROM root)",
            "SpiTupleTable positioned before the start or after the end",
        ),
    ):
        try:
            with c.transaction():
                c.execute(sql)
                c.execute("SELECT pgtrickle.refresh_stream_table('engine')")
        except psycopg.Error as error:
            assert message in str(error), str(error)
        else:
            raise AssertionError("failed to reject an invalid refresh")
        assert e.snapshot(c) == before


def source_heads(c):
    sources = c.execute("""SELECT source_relid::text,
          format('pgtrickle_changes.%I','changes_'||coalesce(source_stable_name,source_relid::text))
        FROM pgtrickle.pgt_change_tracking
        WHERE source_relid IN ('stable_source_a'::regclass,'stable_source_b'::regclass)""")
    return {
        oid: e.one(c, f"SELECT max(lsn)::text FROM {name}")
        for oid, name in sources.fetchall()
    }


def wal_number(lsn):
    upper, lower = lsn.split("/")
    return (int(upper, 16) << 32) + int(lower, 16)


def diff(box, c, cycle, g, physical):
    keys = mutate(c, cycle)
    required = source_heads(c)
    assert len(required) == 2 and all(required.values())
    before = e.snapshot(c)
    old = exact_snapshot(c, keys)
    previous = boundary(c)
    if cycle == 1:
        guarded_failures(c)
    if cycle in (2, 7):

        def interrupted(worker):
            worker.execute("SET LOCAL pg_trickle.refresh_strategy='differential'")
            e.refresh(worker, "engine")

        c = e.interrupt(box, c, interrupted, cycle == 7)
        assert e.snapshot(c) == before
        assert old == exact_snapshot(c, keys) and boundary(c) == previous
        checkpoint(c)
        assert not inventory(c, "differential_rollback")
        e.log(cycle=cycle, recovered="restart" if cycle == 7 else "cancel")
    wal = e.wal(c)
    started = e.now()
    with c.transaction():
        c.execute("SET LOCAL pg_trickle.refresh_strategy='differential'")
        result = e.refresh(c, "engine")
    elapsed = e.ms(started)
    wal_bytes = e.wal(c) - wal
    assert e.one(c, "SELECT g FROM root") == g
    assert anchor(c) == physical
    assert before[0][0] != result[0]
    observed = e.checkpoint(c, "engine")
    assert all(
        wal_number(observed[oid]["lsn"]) >= wal_number(lsn)
        for oid, lsn in required.items()
    )
    e.equal(c, f"SELECT * FROM ({e.QUERY}) s", "SELECT * FROM live")
    images = signed(c, old, exact_snapshot(c, keys), previous)
    if not e.WIDE:
        assert (
            e.one(
                c,
                f"SELECT count(*) FROM live WHERE satz_id=3 AND payload_001='duplicate-{cycle}'",
            )
            == 2
        )
    e.log(
        cycle=cycle,
        generation=g,
        differential_ms=elapsed,
        wal_bytes=wal_bytes,
        signed=images,
        db_bytes=e.size(c),
        frontier=result[0],
        source_heads=required,
    )
    validate_children(c, cycle, paused=cycle == 5)
    return c


def failed_full(box, c):
    before = e.snapshot(c)
    previous = boundary(c)
    c.execute("UPDATE stable_source_a SET payload_001='aborted-full' WHERE satz_id=1")
    direct.lock(c, 104)
    direct.lock(c, 107)
    build, g, leaf = direct.start(c)
    direct.waiting(c, 104)
    direct.indexes(c, leaf, g)
    direct.release(c, 104)
    direct.waiting(c, 107)
    c = direct.recover(box, c, before, build, g)
    assert boundary(c) == previous
    assert e.one(c, "SELECT payload_001 FROM live WHERE satz_id=1") == "diff-4"
    e.log(recovered="full_before_commit")
    return c


def full(box, c):
    previous_generation = e.one(c, "SELECT g FROM root")
    with (
        e.connect(box) as rr,
        e.connect(box) as late,
        e.connect(box) as r,
        ThreadPoolExecutor(1) as pool,
    ):
        old = e.one(c, "SELECT payload_001 FROM report WHERE satz_id=1")
        done = threading.Event()
        samples = []
        job = pool.submit(e.reader, r, done, samples, old, True)

        def retain():
            for session in (rr, late):
                session.execute("SET ROLE reporter")
                session.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
                session.execute("SELECT pg_current_snapshot()")
            assert e.one(rr, "SELECT payload_001 FROM report WHERE satz_id=1") == old

        try:
            e.wait(lambda: samples or job.done())
            answer = direct.publish(box, c, 0, retain)
            e.wait(lambda: job.done() or samples[-1][2])
            assert e.one(rr, "SELECT payload_001 FROM report WHERE satz_id=1") == old
            assert e.one(late, "SELECT payload_001 FROM report WHERE satz_id=1") == old
            c.execute(f"VACUUM (TRUNCATE ON) w{previous_generation}")
            assert e.one(c, f"SELECT pg_relation_size('w{previous_generation}')") > 0

        finally:
            done.set()
            job.result()
        assert not samples[0][2] and samples[-1][2]
        e.log(prepared=e.latency([d for _, d, _ in samples]))
    return answer


def first_differential(box, c, g, physical):
    with (
        e.connect(box) as rr,
        e.connect(box) as reporter,
        ThreadPoolExecutor(1) as pool,
    ):
        rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        old = e.one(rr, "SELECT payload_001 FROM live WHERE satz_id=1")
        samples = []
        done = threading.Event()

        def read():
            reporter.execute("SET ROLE reporter")
            reporter.execute("SET plan_cache_mode=force_generic_plan")
            reporter.execute("SET statement_timeout='2s'")
            reporter.execute(
                "PREPARE differential_point(bigint) AS SELECT payload_001 FROM report WHERE satz_id=$1"
            )
            latest = False
            while not done.is_set():
                started = e.now()
                value = e.one(reporter, "EXECUTE differential_point(1)")
                assert value in (old, "diff-1")
                assert value == "diff-1" or not latest
                latest = value == "diff-1"
                samples.append((e.ms(started), latest))
                time.sleep(0.002)

        job = pool.submit(read)
        try:
            e.wait(lambda: samples or job.done())
            c = diff(box, c, 1, g, physical)
            e.wait(lambda: job.done() or samples[-1][1])
            assert e.one(rr, "SELECT payload_001 FROM live WHERE satz_id=1") == old
        finally:
            done.set()
            job.result()
        assert not samples[0][1] and samples[-1][1]
        e.log(differential_prepared=e.latency([value for value, _ in samples]))
    return c


def exercise(box):
    c = e.connect(box)
    physical = setup(c)
    dependencies = "SELECT pgt_id,source_relid,source_type FROM pgtrickle.pgt_dependencies ORDER BY 1,2"
    initial_dependencies = c.execute(dependencies).fetchall()
    e.log(anchor=physical)
    first, leaf = direct.publish(box, c, 0, mutate=lambda *_: None)
    direct.verify(c, 0, first)
    c = first_differential(box, c, first, physical)
    for cycle in range(2, 5):
        c = diff(box, c, cycle, first, physical)
    c = failed_full(box, c)
    paused = e.state(c, "gold_b")
    c.execute("CREATE TEMP TABLE paused_child AS SELECT * FROM gold_b")
    c = diff(box, c, 5, first, physical)
    second, _ = full(box, c)
    direct.verify(c, first, second, child_b=False)
    assert e.state(c, "gold_b") == paused
    e.equal(c, "SELECT * FROM gold_b", "SELECT * FROM paused_child")
    c.execute("DROP TABLE paused_child")
    for cycle in range(6, 11):
        c = diff(box, c, cycle, second, physical)
    started = e.now()
    drop = direct.retire(c, first, leaf)
    e.log(witness_wait_and_detach_ms=e.ms(started))
    before = e.snapshot(c)
    c = e.interrupt(box, c, drop, True)
    assert e.snapshot(c) == before
    with c.transaction():
        drop(c)
    checkpoint(c)
    assert not inventory(c, "retired")
    e.log(recovered="detached_retirement")
    direct.admit(c)
    assert anchor(c) == physical
    assert c.execute(dependencies).fetchall() == initial_dependencies
    e.equal(c, f"SELECT * FROM ({e.QUERY}) s", "SELECT * FROM live")
    for child in ("gold_a", "gold_b"):
        e.check_child(c, child)
    e.log(passed=True)
    c.close()


def main():
    e.IMAGE = "pg_trickle_e2e:generation-lifecycle"
    with e.box_for_run() as box:
        try:
            exercise(box)
        except Exception:
            print(
                box.get_wrapped_container().logs(tail=50).decode(errors="replace"),
                file=sys.stderr,
            )
            raise


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] not in (["small"], ["wide"]):
        raise RuntimeError("use small or wide with assertions enabled")
    main()

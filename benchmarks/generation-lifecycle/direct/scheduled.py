"""Exercise native scheduled generation jobs in the disposable graph fixture."""

import sys
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import experiment as e
import graph as g
import psycopg
import run as direct
from recovery_probe import checkpoint, inventory

JOBS = "pgtrickle.pgt_scheduler_jobs"


def create_scheduled(c, name, query, mode):
    c.execute(
        "SELECT pgtrickle.create_stream_table(%s,%s,'1s',%s,cdc_mode=>'TRIGGER')",
        (name, query, mode),
    )


def enable(c, enabled, reload=True):
    c.execute(f"ALTER SYSTEM SET pg_trickle.enabled='{'on' if enabled else 'off'}'")
    if reload:
        c.execute("SELECT pg_reload_conf()")
        e.wait(
            lambda: e.one(c, "SHOW pg_trickle.enabled") == ("on" if enabled else "off")
        )


def set_paused(c, paused, *names):
    method = "pause_scheduler" if paused else "resume_scheduler"
    c.execute(f"SELECT pgtrickle.{method}(%s::text[])", (list(names),))


def enqueue(c, schema, ticket):
    c.execute(f"INSERT INTO {schema}.requests(id) VALUES (%s)", (ticket,))


def receipt(c, schema, ticket):
    return c.execute(
        f"SELECT build_id,job_id,published_generation FROM {schema}.requests WHERE id=%s",
        (ticket,),
    ).fetchone()


def complete(c, schema, ticket):
    e.wait(lambda: bool(receipt(c, schema, ticket)[0]))
    info = receipt(c, schema, ticket)
    assert e.one(c, f"SELECT g FROM {schema}.root") == info[2]
    e.log(receipt=schema, ticket=ticket, build=info[0], job=info[1], generation=info[2])
    return info


def wait_gate(c, gate, count=1):
    e.wait(
        lambda: (
            e.one(
                c,
                f"SELECT count(*) FROM pg_locks WHERE classid=7701 AND objid={gate} AND NOT granted",
            )
            >= count
        )
    )


def setup(c):
    g.create = create_scheduled
    g.setup(c)
    for s in g.SCHEMAS:
        c.execute(f"""ALTER TABLE {s}.slots ADD COLUMN build_id bigint,
             ADD COLUMN request_id bigint, ADD COLUMN job_id bigint,
             ADD COLUMN vacuum_nudged_at timestamptz;
          CREATE TABLE {s}.requests(id bigint PRIMARY KEY,build_id bigint UNIQUE,
             job_id bigint UNIQUE,published_generation bigint UNIQUE,
             CHECK ((build_id IS NULL AND job_id IS NULL AND published_generation IS NULL)
                 OR (build_id IS NOT NULL AND job_id IS NOT NULL AND published_generation IS NOT NULL)));""")
        c.execute(f"""CREATE TABLE {s}.binding AS
             SELECT c.oid AS view_oid,p.oid AS selector_oid,c.relowner AS owner_oid,
                    md5(w.ev_action::text) AS rule,md5(pg_get_functiondef(p.oid)) AS body
               FROM pg_class c JOIN pg_rewrite w ON w.ev_class=c.oid
               CROSS JOIN pg_proc p
              WHERE c.oid='{s}.source'::regclass AND w.rulename='_RETURN'
                AND p.oid='{s}.selected()'::regprocedure""")
        assert e.one(c, f"SELECT count(*) FROM {s}.binding") == 1
        enqueue(c, s, 1)
    c.execute(
        "CREATE TABLE ordinary_src(id int PRIMARY KEY, amount int); INSERT INTO ordinary_src VALUES(1,10)"
    )
    create_scheduled(c, "public.ordinary", "SELECT * FROM ordinary_src", "DIFFERENTIAL")


def exact(c, skip=()):
    try:
        for s, sql in g.PARENTS.items():
            e.equal(c, sql, f"SELECT {g.COLUMNS} FROM {s}.source")
        g.compare_children(c, skip)
    except AssertionError:
        return False
    return True


def wait_graph(c, skip=()):
    e.wait(lambda: exact(c, skip))


def failures(c):
    def denied(sql, message):
        try:
            c.execute(sql)
        except psycopg.Error as error:
            assert message in str(error), str(error)
        else:
            raise AssertionError(f"guard did not reject {sql}")

    prior = g.state(c, "ga", "engine")
    for sql in (
        "SELECT pgtrickle.snapshot_stream_table('ga.engine')",
        "SELECT pgtrickle.restore_from_snapshot('ga.engine','public.absent')",
    ):
        denied(sql, "physical snapshots are unavailable")
    for sql in (
        "SELECT pgtrickle.start_shadow_full_refresh('ga.engine')",
        "SELECT pgtrickle.refresh_stream_table('ga.engine')",
        "SELECT pgtrickle.reinitialize_stream_table('ga.engine')",
        "SELECT pgtrickle.alter_stream_table('ga.engine', schedule=>'2s')",
        "SELECT pgtrickle.drop_stream_table('ga.engine', cascade=>true)",
    ):
        denied(sql, "requires scheduled dispatch")
    assert g.state(c, "ga", "engine") == prior
    sources = ("'ga.source'::regclass", "'gb.source'::regclass")
    before = [e.one(c, f"SELECT pg_get_viewdef({rel})") for rel in sources]
    c.execute("SET ROLE graph_owner")
    try:
        denied("ALTER VIEW ga.source RENAME TO stolen_source", "must be owner")
        denied(
            "ALTER FUNCTION gb.selected() RENAME TO stolen_selector", "must be owner"
        )
        denied("UPDATE ga.root SET g=99", "permission denied")
    finally:
        c.execute("RESET ROLE")
    assert before == [e.one(c, f"SELECT pg_get_viewdef({rel})") for rel in sources]
    assert e.one(c, "SHOW pg_trickle.full_refresh_strategy") == "locked"
    e.log(
        guards="restore, export, manual dispatch, reinit, alter, drop, selector and view DDL"
    )


def history_count(c, schema, action):
    via = " AND h.merge_strategy_used='SHADOW_FULL'" if action == "FULL" else ""
    return e.one(
        c,
        f"""SELECT count(*) FROM {e.HISTORY} h JOIN {e.ENGINE} s USING(pgt_id)
        WHERE s.pgt_schema='{schema}' AND s.pgt_name='engine' AND h.action='{action}' AND h.status='COMPLETED'{via}""",
    )


def marker(c, schema):
    return e.one(c, f"SELECT g FROM {schema}.root")


def restart_disabled(box, c):
    # The persisted off setting takes effect only at restart. It lets the
    # harness inspect recovered data before another job can change it.
    enable(c, False, reload=False)
    c = e.restart(box, c)
    assert e.one(c, "SHOW pg_trickle.enabled") == "off"
    return c


def exercise(box, c):
    setup(c)
    direct.lock(c, 103)
    set_paused(c, False, "ga.engine", "gb.engine")
    enable(c, True)
    wait_gate(c, 103, 2)
    running = c.execute(f"""SELECT root_pgt_id,worker_pid FROM {JOBS}
         WHERE status='RUNNING' AND root_pgt_id IN (SELECT pgt_id FROM {e.ENGINE}
              WHERE pgt_schema IN ('ga','gb') AND pgt_name='engine') ORDER BY 1""").fetchall()
    assert len(running) == 2 and len({pid for _, pid in running}) == 2, running
    c.execute("UPDATE ordinary_src SET amount=20 WHERE id=1")
    e.wait(lambda: e.one(c, "SELECT amount FROM ordinary WHERE id=1") == 20)
    e.log(concurrent_workers=running, unrelated_progress=True)
    direct.release(c, 103)
    for s in g.SCHEMAS:
        complete(c, s, 1)
    g.admissions(c)
    wait_graph(c)
    set_paused(c, True, "ga.engine", "gb.engine")
    failures(c)
    set_paused(c, False, "ga.engine", "gb.engine")

    for s in g.SCHEMAS:
        g.mutate(c, s, 1)
    wait_graph(c)
    assert all(history_count(c, s, "DIFFERENTIAL") >= 1 for s in g.SCHEMAS)
    set_paused(c, True, "public.combined")
    paused = g.state(c, "public", "combined")
    c.execute("CREATE TEMP TABLE original_combined AS SELECT * FROM combined")

    with e.connect(box) as rr:
        rr.execute("SET ROLE graph_owner")
        rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        rr.execute(
            "PREPARE old_generation AS SELECT ga.selected(),min(amount) FROM ga.source"
        )
        before = rr.execute("EXECUTE old_generation").fetchone()
        assert before[0] == 1
        direct.lock(c, 103)
        for s in g.SCHEMAS:
            enqueue(c, s, 2)
            c.execute(f"UPDATE {s}.b SET amount=amount+100 WHERE id=14")
        wait_gate(c, 103, 2)
        ready, switched, stop = Event(), Event(), Event()

        def read():
            samples = [0, 0]
            with e.connect(box) as live:
                live.execute("SET ROLE graph_owner")
                live.execute("SET statement_timeout='2s'")
                live.execute(
                    "PREPARE serving AS SELECT ga.selected(),count(*),min(amount) FROM ga.source"
                )
                while not stop.is_set():
                    generation, rows, minimum = live.execute(
                        "EXECUTE serving"
                    ).fetchone()
                    assert (generation, rows, minimum) in ((1, 20, -1), (2, 20, -4))
                    samples[generation - 1] += 1
                    ready.set()
                    if generation == 2:
                        switched.set()
                    time.sleep(0.01)
            return samples

        with ThreadPoolExecutor(1) as pool:
            reader = pool.submit(read)
            try:
                assert ready.wait(10)
                for s in g.SCHEMAS:
                    g.mutate(c, s, 4)
                direct.release(c, 103)
                for s in g.SCHEMAS:
                    complete(c, s, 2)
                wait_graph(c, skip=("combined",))
                assert switched.wait(10)
            finally:
                stop.set()
            samples = reader.result()
        assert all(samples), samples
        e.log(prepared_reader_samples=samples, exact_graph_while_paused=True)
        assert rr.execute("EXECUTE old_generation").fetchone() == before
        assert marker(c, "ga") == 2
        assert g.state(c, "public", "combined") == paused
        e.equal(c, "SELECT * FROM original_combined", "SELECT * FROM combined")
        enqueue(c, "ga", 3)
        c.execute("UPDATE ga.b SET amount=amount+101 WHERE id=15")
        e.wait(
            lambda: e.one(
                c,
                f"""SELECT EXISTS(SELECT FROM {JOBS}
           WHERE outcome_detail LIKE '%generation capacity%'
             AND root_pgt_id=(SELECT pgt_id FROM {e.ENGINE} WHERE pgt_schema='ga' AND pgt_name='engine'))""",
            )
        )
        assert receipt(c, "ga", 3) == (None, None, None)
        assert e.one(c, "SELECT count(*) FROM ga.slots WHERE g>0") == 2
        assert e.one(c, "SELECT pg_relation_size('ga.w1')") > 0
        e.log(capacity_deferred=True, retained_generation=before[0])
        direct.lock(c, 103)
        rr.execute("COMMIT")

    # The native reaper owns the durable abandoned-build protocol.
    wait_gate(c, 103)
    interrupted = e.one(
        c, "SELECT max(build_id) FROM pgtrickle.pgt_shadow_builds WHERE pgt_schema='ga'"
    )
    assert marker(c, "ga") == 2 and receipt(c, "ga", 3) == (None, None, None)
    before_crash = g.state(c, "ga", "engine")
    c = restart_disabled(box, c)
    assert g.state(c, "ga", "engine") == before_crash
    assert marker(c, "ga") == 2 and receipt(c, "ga", 3) == (None, None, None)
    set_paused(c, False, "public.combined")
    enable(c, True)
    after = complete(c, "ga", 3)
    assert after[0] != interrupted
    assert e.one(
        c, f"SELECT state FROM pgtrickle.pgt_shadow_builds WHERE build_id={interrupted}"
    ) in ("ABORTED", "FAILED")
    assert not e.one(
        c, f"SELECT EXISTS(SELECT FROM ga.slots WHERE build_id={interrupted})"
    )
    e.log(recovered="abandoned_build", old_build=interrupted, new_build=after[0])

    direct.lock(c, 108)
    enqueue(c, "gb", 3)
    c.execute("UPDATE gb.b SET amount=amount+120 WHERE id=16")
    wait_gate(c, 108)
    committed = complete(c, "gb", 3)
    count = history_count(c, "gb", "FULL")
    assert (
        e.one(c, f"SELECT status FROM {JOBS} WHERE job_id={committed[1]}") == "RUNNING"
    )
    before_crash = g.state(c, "gb", "engine")
    c = restart_disabled(box, c)
    assert g.state(c, "gb", "engine") == before_crash
    assert receipt(c, "gb", 3) == committed and marker(c, "gb") == committed[2]
    enable(c, True)
    for s in g.SCHEMAS:
        g.mutate(c, s, 7)
    wait_graph(c)
    assert history_count(c, "gb", "FULL") == count
    assert receipt(c, "gb", 3) == committed
    e.wait(
        lambda: (
            e.one(c, f"SELECT status FROM {JOBS} WHERE job_id={committed[1]}")
            == "SUCCEEDED"
        )
    )
    e.log(recovered="committed_before_job_ack", receipt=committed)
    counts = {}
    for s in g.SCHEMAS:
        e.wait(lambda s=s: e.one(c, f"SELECT count(*) FROM {s}.slots WHERE g>0") == 1)
        full = history_count(c, s, "FULL")
        diff = history_count(c, s, "DIFFERENTIAL")
        assert full == 3 and diff >= 2, (s, full, diff)
        counts[s] = {"full": full, "differential": diff, "retained": 1}
        assert e.one(c, f"SELECT count(*) FROM {s}.engine") == 0
    set_paused(
        c,
        True,
        "ga.engine",
        "gb.engine",
        "public.ordinary",
        *(f"public.{name}" for name in g.CHILDREN),
    )
    checkpoint(c)
    assert not inventory(c, "scheduled_final")
    assert not e.one(
        c, f"SELECT EXISTS(SELECT FROM {e.HISTORY} WHERE was_full_fallback)"
    )
    assert exact(c)
    e.log(passed=True, exact_graph=True, counts=counts)
    c.close()


def main():
    e.IMAGE = "pg_trickle_e2e:generation-scheduled"
    container = e.box_for_run().with_command(
        "postgres -c pg_trickle.change_buffer_durability=logged "
        "-c pg_trickle.scheduler_interval_ms=100 -c pg_trickle.min_schedule_seconds=1 "
        "-c pg_trickle.parallel_refresh_mode=on -c pg_trickle.max_parallel_workers=4 -c pg_trickle.shadow_max_concurrent_builds=2 "
        "-c autovacuum_naptime=1s -c autovacuum_max_workers=4 -c max_worker_processes=16"
    )
    with container as box:
        c = e.connect(box)
        try:
            enable(c, False)
            exercise(box, c)
        except Exception:
            print(
                box.get_wrapped_container().logs(tail=65).decode(errors="replace"),
                file=sys.stderr,
            )
            raise


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] != ["small"]:
        raise RuntimeError("use small with assertions enabled")
    main()

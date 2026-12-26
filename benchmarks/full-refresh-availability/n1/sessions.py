"""N1 disposable client admission. No connection at import time."""

import json
import time

SETTINGS = {
    "lock_timeout": "25ms",
    # The scheduler imposes a 100 ms minimum. Only guarded manual refreshes qualify.
    "pg_trickle.enabled": "off",
    "pg_trickle.full_refresh_strategy": "locked",
    "pg_trickle.cdc_trigger_mode": "statement",
    "pg_trickle.compact_threshold": "0",
    "wal_level": "logical",
    "fsync": "on",
    "synchronous_commit": "on",
    "full_page_writes": "on",
    "max_prepared_transactions": "4",
    "shared_buffers": "1GB",
    "work_mem": "64MB",
    "maintenance_work_mem": "1GB",
    "max_wal_size": "4GB",
    "max_worker_processes": "64",
    "max_parallel_workers": "16",
    "max_parallel_workers_per_gather": "4",
}
OPTIONS = "-c lock_timeout=25ms"
SERVER = ["postgres", "-c", "shared_preload_libraries=pg_trickle", "-c",
          "statement_timeout=480s", *(arg for k, v in SETTINGS.items() for arg in ("-c", f"{k}={v}"))]
# Use one connection factory even for fixture setup. No unguarded psql subprocess.
CHECK = """
SELECT pg_backend_pid(), leader_pid, current_user, current_setting('application_name'),
       current_setting('transaction_isolation'), clock_timestamp()::text,
       json_object_agg(k, current_setting(k)) OVER ()
FROM pg_stat_activity CROSS JOIN unnest(%s::text[]) AS config(k)
WHERE pid = pg_backend_pid() LIMIT 1
"""


def verify(row, name, isolation):
    if not row or not row[0] or row[3:5] != (name, isolation) or row[6] != SETTINGS:
        raise RuntimeError(f"unverified N1 session {name}")


def check_session(conn, name, phase, log, isolation="read committed"):
    row = conn.execute(CHECK, (list(SETTINGS),)).fetchone()
    log.write(json.dumps(dict(phase=phase, monotonic_ns=time.monotonic_ns(), row=row)) + "\n")
    log.flush()
    verify(row, name, isolation)


def connect(dsn, name, log):
    import psycopg

    conn = psycopg.connect(dsn, application_name=name, options=OPTIONS,
                           connect_timeout=5, autocommit=True, prepare_threshold=None)
    try:
        check_session(conn, name, "before-work", log)
        return conn
    except BaseException:
        conn.close()
        raise


def import_snapshot(conn, name, snapshot, log):
    from psycopg import sql

    conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    try:
        conn.execute(sql.SQL("SET TRANSACTION SNAPSHOT {}").format(sql.Literal(snapshot)))
        check_session(conn, name, "imported", log, "repeatable read")
    except BaseException:
        conn.execute("ROLLBACK")
        raise

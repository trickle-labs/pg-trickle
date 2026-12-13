"""Sample bounded-reader memory and MERGE temp I/O in a disposable E2E container.

Run after building the candidate image: python3 tests/repro/bounded_stage_memory.py
Set PGT_PROBE_IMAGE to an immutable image ID to pin the tested build. PostgreSQL
memory-context samples are lower bounds on peaks; temp blocks cover the MERGE.
"""

import os
import re
import subprocess
import time

NAME = f"pgt-1678-memory-probe-{os.getpid()}"
IMAGE = os.environ.get("PGT_PROBE_IMAGE", "pg_trickle_e2e:latest")


def docker(*args):
    return subprocess.run(
        ["docker", *args], check=True, text=True, capture_output=True, timeout=180
    ).stdout.strip()


def psql(sql):
    return docker(
        "exec",
        NAME,
        "psql",
        "-XAtq",
        "-U",
        "postgres",
        "-d",
        "postgres",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        sql,
    )


def session():
    return subprocess.Popen(
        [
            "docker",
            "exec",
            "-i",
            NAME,
            "psql",
            "-XAtq",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )


def command(proc, sql, marker):
    proc.stdin.write(sql + "\n\\echo " + marker + "\n")
    proc.stdin.flush()
    lines = []
    for line in proc.stdout:
        if line.strip() == marker:
            return "".join(lines).strip()
        lines.append(line)
    raise RuntimeError("psql ended: " + proc.stderr.read())


def run(mode, size):
    suffix = f"{mode}_{size}"
    source, st = f"src_{suffix}", f"st_{suffix}"
    psql(
        f"CREATE TABLE {source}(id int PRIMARY KEY, v int NOT NULL, payload text); INSERT INTO {source} SELECT g,g,repeat(md5(g::text),16) FROM generate_series(1,{size}) g"
    )
    if mode == "poll":
        view = f"mv_{suffix}"
        psql(
            f"CREATE MATERIALIZED VIEW {view} AS SELECT * FROM {source}; CREATE UNIQUE INDEX ON {view}(id)"
        )
        relation = view
    else:
        relation = source
    psql(
        f"SET pg_trickle.matview_polling=on; SELECT pgtrickle.create_stream_table('{st}', 'SELECT max(v) AS mx, count(*) AS n, sum(length(payload)) AS bytes FROM {relation}', '1h', 'DIFFERENTIAL'); SELECT pgtrickle.pause_scheduler(ARRAY['public.{st}'])"
    )
    psql(f"DELETE FROM {source} WHERE id={size}")
    if mode == "poll":
        psql(f"REFRESH MATERIALIZED VIEW {relation}")
    ident = int(
        psql(f"SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_name='{st}'")
    )
    blocker, refresh = session(), session()
    command(blocker, f"SELECT pg_advisory_lock({ident},1);", "LOCKED")
    pid = int(command(refresh, "SELECT pg_backend_pid();", "PID"))
    refresh.stdin.write(
        f"SET statement_timeout='120s'; SET pg_trickle.matview_polling=on; SET pg_trickle.refresh_strategy='differential'; SET work_mem='1MB'; SET pg_trickle.test_chaos_phase='input_boundary'; SET pg_trickle.test_chaos_for_table='{st}'; SELECT pgtrickle.refresh_stream_table('{st}');\n\\echo DONE\n"
    )
    refresh.stdin.flush()
    for _ in range(300):
        if (
            psql(
                f"SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid={pid} AND wait_event_type='Lock' AND application_name LIKE 'pgt_atomicity:{ident}:input_boundary:%')"
            )
            == "t"
        ):
            break
        time.sleep(0.1)
    else:
        raise RuntimeError("barrier not reached")
    if mode == "poll":
        psql(
            f"INSERT INTO {source} VALUES ({size + 1},{size + 1}, repeat('x',512)); REFRESH MATERIALIZED VIEW CONCURRENTLY {relation}"
        )
    else:
        psql(f"DELETE FROM {source} WHERE id BETWEEN {size // 2} AND {size - 1}")
    psql("SELECT pg_stat_statements_reset()")
    sampler = subprocess.Popen(
        [
            "docker",
            "exec",
            "-e",
            "PGAPPNAME=pgt1678_sampler",
            NAME,
            "psql",
            "-XAtq",
            "-U",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            f"DO $$ BEGIN FOR i IN 1..4000 LOOP PERFORM pg_log_backend_memory_contexts({pid}); PERFORM pg_sleep(0.005); END LOOP; END $$",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    for _ in range(100):
        sampler_pid = psql(
            "SELECT pid FROM pg_stat_activity WHERE application_name='pgt1678_sampler' AND state='active'"
        )
        if sampler_pid:
            break
        time.sleep(0.05)
    else:
        raise RuntimeError("sampler did not start")
    command(blocker, f"SELECT pg_advisory_unlock({ident},1);", "RELEASED")
    lines = []
    for line in refresh.stdout:
        if line.strip() == "DONE":
            break
        lines.append(line)
    else:
        raise RuntimeError("refresh failed: " + refresh.stderr.read())
    psql(f"SELECT pg_cancel_backend({int(sampler_pid)})")
    sampler.wait(timeout=20)
    sampler_error = sampler.stderr.read()
    if (
        sampler.returncode
        and "canceling statement due to user request" not in sampler_error
    ):
        raise RuntimeError(sampler_error)
    result = psql(f"SELECT mx,n,bytes FROM {st}")
    expected = f"{size - 1}|{size - 1}|{(size - 1) * 512}"
    if result != expected:
        raise AssertionError((mode, size, result, expected))
    history = psql(
        f"SELECT h.action,h.status,h.was_full_fallback FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables t USING(pgt_id) WHERE t.pgt_name='{st}' ORDER BY h.refresh_id DESC LIMIT 1"
    )
    stats = psql(
        "SELECT calls,rows,temp_blks_read,temp_blks_written FROM pg_stat_statements WHERE query ILIKE 'MERGE%_bounded_stage_scan%' ORDER BY total_exec_time DESC LIMIT 1"
    )
    logs = subprocess.run(
        ["docker", "logs", NAME], text=True, capture_output=True, check=True
    ).stderr
    values, totals = [], []
    for line in logs.splitlines():
        if f"[{pid}]" in line and ("SPI TupTable:" in line or "Grand total:" in line):
            m = re.search(r"(\d+) used", line)
            if m:
                (values if "SPI TupTable:" in line else totals).append(int(m.group(1)))
    print(
        f"{mode} size={size} pid={pid} spi_samples={len(values)} spi_max_used={max(values) if values else None} total_samples={len(totals)} total_max_used={max(totals) if totals else None} merge_stats={stats!r} result={result} history={history}",
        flush=True,
    )
    if history != "DIFFERENTIAL|COMPLETED|f":
        raise AssertionError(f"unexpected refresh history: {history}")
    if not values or max(values) >= 2 * 1024 * 1024:
        raise AssertionError(f"missing or excessive SPI tuple-table samples: {values}")
    fields = stats.split("|")
    if len(fields) != 4 or int(fields[0]) != 1:
        raise AssertionError(f"expected one measured MERGE: {stats!r}")
    for proc in (blocker, refresh):
        proc.stdin.write("\\q\n")
        proc.stdin.flush()
        proc.wait(timeout=10)
    return int(fields[3])


def main():
    print(
        "image=" + docker("image", "inspect", IMAGE, "--format", "{{.Id}}"), flush=True
    )
    created = False
    try:
        docker(
            "run",
            "-d",
            "--name",
            NAME,
            "-e",
            "POSTGRES_PASSWORD=postgres",
            IMAGE,
            "postgres",
            "-c",
            "shared_preload_libraries=pg_trickle,pg_stat_statements",
            "-c",
            "pg_stat_statements.track=all",
        )
        created = True
        for _ in range(180):
            try:
                logs = subprocess.run(
                    ["docker", "logs", NAME], text=True, capture_output=True, check=True
                ).stdout
                if (
                    "PostgreSQL init process complete" in logs
                    and psql("SELECT 1") == "1"
                ):
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("container did not start")
        psql("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        for mode in ("poll", "cdc"):
            small, large = (run(mode, size) for size in (5000, 50000))
            if not 0 < small < large:
                raise AssertionError(
                    f"expected increasing MERGE temp writes for {mode}: {small}, {large}"
                )
    finally:
        if created:
            subprocess.run(
                ["docker", "rm", "-f", NAME], capture_output=True, check=True
            )


if __name__ == "__main__":
    main()

"""Sample bounded-reader memory and MERGE temp I/O in a disposable E2E container.

Run after building the candidate image: python3 tests/repro/bounded_stage_memory.py
Set PGT_PROBE_IMAGE to an immutable image ID to pin the tested build. PostgreSQL
memory-context samples are lower bounds on peaks; temp blocks cover the MERGE.
Set PGT_PROBE_NEGATIVE_CONTROL=1 to require excessive SPI memory on a pre-fix image.
Set PGT_PROBE_BENCHMARK=1 to time three 50,000-row MERGEs per mode without sampling.
"""

import os
import re
import statistics
import subprocess
import sys
import time

NAME = f"pgt-1678-memory-probe-{os.getpid()}"
IMAGE = os.environ.get("PGT_PROBE_IMAGE", "pg_trickle_e2e:latest")
NEGATIVE_CONTROL = os.environ.get("PGT_PROBE_NEGATIVE_CONTROL") == "1"
BENCHMARK = os.environ.get("PGT_PROBE_BENCHMARK") == "1"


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


def run(mode, size, wide=False, repetition=0):
    suffix = f"{mode}_{size}{'_wide' if wide else ''}_{repetition}"
    source, st = f"src_{suffix}", f"st_{suffix}"
    width = 4096 if wide else 512
    payload = (
        "(SELECT string_agg(md5(g::text || ':' || part::text), '' ORDER BY part) "
        "FROM generate_series(1,128) part)"
        if wide
        else "repeat(md5(g::text),16)"
    )
    psql(f"CREATE TABLE {source}(id int PRIMARY KEY, v int NOT NULL, payload text)")
    if wide:
        psql(f"ALTER TABLE {source} ALTER COLUMN payload SET STORAGE PLAIN")
    psql(f"INSERT INTO {source} SELECT g,g,{payload} FROM generate_series(1,{size}) g")
    if wide:
        stored_bytes = int(
            psql(f"SELECT pg_column_size(payload) FROM {source} WHERE id=1")
        )
        if stored_bytes < width * 3 // 4:
            raise AssertionError(
                f"wide payload compressed unexpectedly: {stored_bytes}"
            )
    if mode == "poll":
        view = f"mv_{suffix}"
        if wide:
            psql(
                f"CREATE MATERIALIZED VIEW {view} AS SELECT * FROM {source} WITH NO DATA"
            )
            psql(
                f"ALTER MATERIALIZED VIEW {view} ALTER COLUMN payload SET STORAGE PLAIN"
            )
            psql(f"REFRESH MATERIALIZED VIEW {view}")
            psql(f"CREATE UNIQUE INDEX ON {view}(id)")
        else:
            psql(
                f"CREATE MATERIALIZED VIEW {view} AS SELECT * FROM {source}; CREATE UNIQUE INDEX ON {view}(id)"
            )
        relation = view
    else:
        relation = source
    psql(
        f"SET pg_trickle.matview_polling=on; SELECT pgtrickle.create_stream_table('{st}', 'SELECT max(v) AS mx, count(*) AS n, sum(length(payload)) AS bytes FROM {relation}', '1h', 'DIFFERENTIAL'); SELECT pgtrickle.pause_scheduler(ARRAY['public.{st}'])"
    )
    if wide:
        stable = psql(
            f"SELECT source_stable_name::text FROM pgtrickle.pgt_change_tracking WHERE source_relid='{relation}'::regclass"
        )
        if not re.fullmatch(r"[a-zA-Z0-9_]+", stable):
            raise AssertionError(f"unexpected buffer name: {stable!r}")
        buffer = f'pgtrickle_changes."changes_{stable}"'
        psql(f"ALTER TABLE {buffer} ALTER COLUMN payload SET STORAGE PLAIN")
        image = f'pgtrickle_changes."snapshot_{stable}"' if mode == "poll" else source
        if mode == "poll":
            psql(f"ALTER TABLE {image} ALTER COLUMN payload SET STORAGE PLAIN")
        row_bytes = int(psql(f"SELECT pg_column_size(t) FROM {image} t WHERE id=1"))
        if row_bytes < width * 3 // 4:
            raise AssertionError(f"wide fixture is not stored inline: {row_bytes}")
        print(f"{mode} inline_row_bytes={row_bytes}", flush=True)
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
            f"INSERT INTO {source} VALUES ({size + 1},{size + 1}, repeat('x',{width})); REFRESH MATERIALIZED VIEW CONCURRENTLY {relation}"
        )
    else:
        psql(f"DELETE FROM {source} WHERE id BETWEEN {size // 2} AND {size - 1}")
        if wide:
            row_bytes = int(
                psql(
                    f"SELECT pg_column_size(t) FROM {buffer} t WHERE action='D' ORDER BY change_id DESC LIMIT 1"
                )
            )
            if row_bytes < width * 3 // 4:
                raise AssertionError(f"wide CDC row is not stored inline: {row_bytes}")
            print(f"{mode} inline_cdc_row_bytes={row_bytes}", flush=True)
    psql("SELECT pg_stat_statements_reset()")
    sampler = None
    if not BENCHMARK:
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
    if sampler is not None:
        psql(f"SELECT pg_cancel_backend({int(sampler_pid)})")
        sampler.wait(timeout=20)
        sampler_error = sampler.stderr.read()
        if (
            sampler.returncode
            and "canceling statement due to user request" not in sampler_error
        ):
            raise RuntimeError(sampler_error)
    result = psql(f"SELECT mx,n,bytes FROM {st}")
    expected = f"{size - 1}|{size - 1}|{(size - 1) * width}"
    if result != expected:
        raise AssertionError((mode, size, result, expected))
    history = psql(
        f"SELECT h.action,h.status,h.was_full_fallback FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables t USING(pgt_id) WHERE t.pgt_name='{st}' ORDER BY h.refresh_id DESC LIMIT 1"
    )
    stats = psql(
        "SELECT calls,rows,temp_blks_read,temp_blks_written,round(total_exec_time::numeric,3) FROM pg_stat_statements WHERE query ILIKE 'MERGE%_bounded_stage_scan%' ORDER BY total_exec_time DESC LIMIT 1"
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
        f"{mode} size={size} width={width} pid={pid} spi_samples={len(values)} spi_max_used={max(values) if values else None} total_samples={len(totals)} total_max_used={max(totals) if totals else None} merge_stats={stats!r} result={result} history={history}",
        flush=True,
    )
    if history != "DIFFERENTIAL|COMPLETED|f":
        raise AssertionError(f"unexpected refresh history: {history}")
    if not BENCHMARK and not values:
        raise AssertionError("no SPI tuple-table samples captured")
    if not BENCHMARK and not NEGATIVE_CONTROL and max(values) >= 2 * 1024 * 1024:
        raise AssertionError(f"excessive SPI tuple-table samples: {values}")
    fields = stats.split("|")
    if len(fields) != 5 or int(fields[0]) != 1:
        raise AssertionError(f"expected one measured MERGE: {stats!r}")
    for proc in (blocker, refresh):
        proc.stdin.write("\\q\n")
        proc.stdin.flush()
        proc.wait(timeout=10)
    return int(fields[3]), max(values) if values else None, float(fields[4])


def assert_bounded_growth(mode, width, small_peak, large_peak):
    """Allow missed transient samples but reject cardinality-dependent growth."""
    # Two full batches of payload plus allocator/tuple overhead is generous
    # compared with the sampled peaks; the separate 2 MiB ceiling still applies.
    sampling_slack = 2 * 32 * width + 64 * 1024
    if large_peak > small_peak + sampling_slack:
        raise AssertionError(
            f"SPI memory grew with cardinality for {mode} width={width}: "
            f"{small_peak} -> {large_peak} bytes (slack={sampling_slack})"
        )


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
            if BENCHMARK:
                times = [run(mode, 50000, repetition=i)[2] for i in range(3)]
                print(
                    f"{mode} merge_ms={times} median_ms={statistics.median(times)}",
                    flush=True,
                )
                continue
            if NEGATIVE_CONTROL:
                _, peak, _ = run(mode, 50000)
                if peak < 2 * 1024 * 1024:
                    raise AssertionError(
                        f"negative control did not detect excessive SPI memory for {mode}: {peak}"
                    )
                continue
            # Check growth at both widths, not only a fixed ceiling per sample.
            for wide in (False, True):
                width = 4096 if wide else 512
                (small, small_peak, _), (large, large_peak, _) = (
                    run(mode, size, wide=wide) for size in (5000, 50000)
                )
                if not 0 < small < large:
                    raise AssertionError(
                        f"expected increasing MERGE temp writes for {mode} width={width}: "
                        f"{small}, {large}"
                    )
                assert_bounded_growth(mode, width, small_peak, large_peak)
    except subprocess.CalledProcessError as error:
        print(error.stdout or "", error.stderr or "", file=sys.stderr)
        raise
    finally:
        if created:
            subprocess.run(
                ["docker", "rm", "-f", NAME], capture_output=True, check=True
            )


if __name__ == "__main__":
    main()

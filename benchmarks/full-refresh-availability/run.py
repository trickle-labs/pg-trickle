#!/usr/bin/env python3
"""Run the #1561 locked-versus-shadow FULL qualification on PG 18.7."""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
import math
import os
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
PLAN = ROOT / "plans" / "PLAN_FULL_REFRESH_AVAILABILITY.md"
RESULTS = Path(__file__).resolve().parent / "results"
ROWS = (100_000, 1_000_000, 5_000_000, 25_000_000)
SILVER_SIZE_TARGET_BYTES = 11_000_000_000
SILVER_SIZE_TOLERANCE = 0.15
DISK_HEADROOM_FACTOR = 2.5
CONTAINER_CPUS = 10
CONTAINER_MEMORY_BYTES = 8 * 1024**3
PIN_BUFFER_LIMIT_BYTES = 16 * 1024**3
DEFAULT_DIFF_IMAGE_LIMIT = 5_000_000
LARGE_DIFF_IMAGE_LIMIT = 25_000_000
LARGE_DIFF_MIN_INITIAL_FREE_BYTES = 500_000_000_000
DISK_SOFT_STOP_BUFFER_BYTES = 100_000_000_000
LARGE_DIFF_MIN_DOCKER_MEMORY_BYTES = 10 * 1024**3
LARGE_DIFF_MIN_MEM_AVAILABLE_BYTES = 8 * 1024**3
QUALIFICATION_PROFILE = {
    "default_strategy": "locked", "max_concurrent_builds": 1,
    "max_catchup_rounds": 20,
    "max_no_progress_rounds": 3, "cutover_rows_threshold": 10_000,
    "cutover_lock_wait_ms": 25, "cutover_deadline_ms": 10_000,
    "max_build_duration_s": 7200, "max_pin_buffer_bytes": PIN_BUFFER_LIMIT_BYTES,
    "max_diff_rows": DEFAULT_DIFF_IMAGE_LIMIT,
    "disk_headroom_factor": 2.5,
}
QUALIFICATION_STARTUP_SETTINGS = (
    "shared_preload_libraries=pg_trickle,pg_stat_statements,auto_explain", "wal_level=logical",
    "max_worker_processes=64", "max_parallel_workers=16", "max_parallel_workers_per_gather=4",
    "shared_buffers=1GB", "work_mem=64MB", "maintenance_work_mem=1GB", "max_wal_size=4GB",
    "pg_trickle.delta_work_mem=256",
    "track_io_timing=on", "track_wal_io_timing=on", "pg_stat_statements.track=all",
    "pg_stat_statements.max=100000", "pg_trickle.cdc_trigger_mode=statement",
    "pg_trickle.parallel_refresh_mode=on", "pg_trickle.planner_aggressive=off",
    "pg_trickle.scheduler_interval_ms=100", "pg_trickle.min_schedule_seconds=1",
    "pg_trickle.shadow_snapshot_lock_wait_ms=250", "pg_trickle.shadow_snapshot_deadline_ms=120000",
    "pg_trickle.shadow_max_build_duration_s=7200",
    f"pg_trickle.shadow_max_pin_buffer_bytes={PIN_BUFFER_LIMIT_BYTES}",
    "pg_trickle.shadow_max_catchup_rounds=20",
    f"pg_trickle.shadow_max_diff_rows={DEFAULT_DIFF_IMAGE_LIMIT}",
    "auto_explain.log_min_duration=10ms",
    "auto_explain.log_analyze=on", "auto_explain.log_buffers=on",
    "auto_explain.log_nested_statements=on", "auto_explain.log_format=json", "timezone=UTC",
    "log_lock_waits=on", "deadlock_timeout=50ms",
    "log_line_prefix=%m [%p] app=%a db=%d user=%u ",
)
QUALIFICATION_STARTUP_PROFILE = {
    "shared_preload_libraries": "pg_trickle,pg_stat_statements,auto_explain",
    "wal_level": "logical", "max_worker_processes": 64,
    "max_parallel_workers": 16, "max_parallel_workers_per_gather": 4,
    "shared_buffers_bytes": 1024**3, "work_mem_bytes": 64 * 1024**2,
    "maintenance_work_mem_bytes": 1024**3, "max_wal_size_bytes": 4 * 1024**3,
    "delta_work_mem_mb": 256, "track_io_timing": True,
    "track_wal_io_timing": True, "pg_stat_statements_track": "all",
    "pg_stat_statements_max": 100_000, "cdc_trigger_mode": "statement",
    "parallel_refresh_mode": True, "planner_aggressive": False,
    "scheduler_interval_ms": 100, "min_schedule_seconds": 1,
    "shadow_snapshot_lock_wait_ms": 250, "shadow_snapshot_deadline_ms": 120_000,
    "auto_explain_log_min_duration_ms": 10, "auto_explain_log_analyze": True,
    "auto_explain_log_buffers": True, "auto_explain_log_nested_statements": True,
    "auto_explain_log_format": "json", "timezone": "UTC",
    "log_lock_waits": True, "deadlock_timeout_ms": 50,
    "log_line_prefix": "%m [%p] app=%a db=%d user=%u ",
}
COORDINATOR_ID_ENV = "PGTRICKLE_FFAVAIL_COORDINATOR_ID"
MEMORY_OVERRIDE_ENV = "PGTRICKLE_FFAVAIL_MEMORY_OVERRIDE_ONCE"
TERMINAL = {"COMPLETED", "ABORTED", "FAILED"}
PAYLOADS = 52
SOURCE_WRITER_RATE = 5.0
OTHER_WRITER_RATE = 1.0
LOCK_LOG_WAIT_THRESHOLD_MS = 50.0
SILVER_READER_WAIT_LIMIT_MS = 50.0
_DATABASE_PASSWORD: str | None = None


def qualification_startup_settings(max_diff_rows: int = DEFAULT_DIFF_IMAGE_LIMIT) -> tuple[str, ...]:
    if max_diff_rows not in {DEFAULT_DIFF_IMAGE_LIMIT, LARGE_DIFF_IMAGE_LIMIT}:
        raise RunError(f"unsupported signed-image limit: {max_diff_rows}")
    key = "pg_trickle.shadow_max_diff_rows="
    return tuple(item for item in QUALIFICATION_STARTUP_SETTINGS if not item.startswith(key)) + (
        f"{key}{max_diff_rows}",
    )


def is_immutable_image_id(image: str) -> bool:
    return re.fullmatch(r"sha256:[0-9a-f]{64}", image) is not None


def redact_container_inspect(inspect: Any) -> Any:
    if not isinstance(inspect, dict):
        return inspect
    safe = json.loads(json.dumps(inspect))
    sensitive_value = re.compile(
        r"(?i)(password|passwd|passfile|token|secret|sslpassword|sslkey|sslcert)(?:\s*=\s*|\s+)"
        r"('[^']*'|\"[^\"]*\"|[^\s,;]+)"
    )
    connection_uri = re.compile(r"(?i)postgres(?:ql)?://[^\s,;]+")

    def redact_fields(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: "<redacted>" if re.search(
                    r"password|passwd|secret|token|credential|conninfo|connection|passfile", key, re.I
                ) else redact_fields(item)
                for key, item in value.items()
            }
        elif isinstance(value, list):
            return [redact_fields(item) for item in value]
        elif isinstance(value, str):
            redacted = sensitive_value.sub(r"\1=<redacted>", value)
            return connection_uri.sub("<redacted connection URI>", redacted)
        return value

    safe = redact_fields(safe)
    config = safe.get("Config")
    if isinstance(config, dict):
        config.pop("Env", None)
    return safe


def redact_pg_settings(settings: Any) -> Any:
    if not isinstance(settings, dict):
        raise RunError("PostgreSQL settings capture is not an object")
    safe = json.loads(json.dumps(settings))
    sensitive_key = re.compile(r"password|passwd|secret|token|credential|conninfo|passfile|command", re.I)
    sensitive_value = re.compile(
        r"(?i)(password|passwd|passfile|token|secret|sslpassword|sslkey|sslcert)(?:\s*=\s*|\s+)"
        r"('[^']*'|\"[^\"]*\"|[^\s,;]+)"
    )
    connection_uri = re.compile(r"(?i)postgres(?:ql)?://[^\s,;]+")
    for key, entry in safe.items():
        if sensitive_key.search(key):
            if isinstance(entry, dict) and "setting" in entry:
                entry["setting"] = "<redacted>"
            else:
                safe[key] = "<redacted>"
        elif isinstance(entry, dict) and isinstance(entry.get("setting"), str):
            redacted = sensitive_value.sub(r"\1=<redacted>", entry["setting"])
            entry["setting"] = connection_uri.sub("<redacted connection URI>", redacted)
    return safe


def new_database_password() -> str:
    global _DATABASE_PASSWORD
    _DATABASE_PASSWORD = secrets.token_urlsafe(32)
    return _DATABASE_PASSWORD


def database_password() -> str:
    if _DATABASE_PASSWORD is None:
        raise RunError("temporary PostgreSQL password has not been initialized")
    return _DATABASE_PASSWORD


class RunError(RuntimeError):
    pass


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def initial_disk_reserve_bytes(rows: int) -> int:
    max_expected_silver = SILVER_SIZE_TARGET_BYTES * (1 + SILVER_SIZE_TOLERANCE) * rows / ROWS[-1]
    return math.ceil(max_expected_silver * DISK_HEADROOM_FACTOR)


def docker_memory_exceeds_cap(memory_bytes: Any) -> bool:
    return type(memory_bytes) is int and memory_bytes > CONTAINER_MEMORY_BYTES


def linux_mem_available_bytes(meminfo: str) -> int:
    match = re.search(r"^MemAvailable:\s+(\d+)\s+kB$", meminfo, re.MULTILINE)
    if not match:
        raise RunError("Docker VM MemAvailable is missing or invalid")
    return int(match.group(1)) * 1024


def full_scale_run_authorized(rows: int, qualification_id: str | None, coordinator_id: str | None) -> bool:
    return rows != ROWS[-1] or bool(qualification_id and qualification_id == coordinator_id)


def memory_gate_override_authorized(rows: int, mode: str, strategy: str,
                                   qualification_id: str | None,
                                   coordinator_id: str | None,
                                   memory_override_id: str | None) -> bool:
    return (
        rows == ROWS[-1]
        and mode == "insert" and strategy == "shadow"
        and bool(qualification_id)
        and qualification_id == coordinator_id == memory_override_id
    )


def classify_memory_gate_blockers(blockers: list[str], override_requested: bool) -> tuple[list[str], list[str], bool]:
    memory = [item for item in blockers if item.startswith(("Docker total memory", "Docker VM MemAvailable"))]
    other = [item for item in blockers if item not in memory]
    return memory, other, override_requested and bool(memory) and not other


def write_headroom_monitor(
    path: Path,
    minimum_free_bytes: int,
    protected_reserve_bytes: int,
    soft_stop_free_bytes: int,
) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps({
            "minimum_free_bytes": minimum_free_bytes,
            "protected_reserve_bytes": protected_reserve_bytes,
            "soft_stop_free_bytes": soft_stop_free_bytes,
            "sample_interval_seconds": 2,
        }, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)


def parse_df_root_space(output: str) -> dict[str, int]:
    rows = [line.split() for line in output.splitlines() if line.strip()]
    if len(rows) < 2 or len(rows[-1]) < 6:
        raise RunError("Docker VM root filesystem report is missing capacity columns")
    try:
        return {"total_bytes": int(rows[-1][-5]), "free_bytes": int(rows[-1][-3])}
    except ValueError as exc:
        raise RunError("Docker VM root filesystem capacity is not an integer") from exc


def docker_vm_root_space(container: str) -> dict[str, int]:
    result = command(["docker", "exec", container, "df", "-B1", "-P", "/"])
    return parse_df_root_space(result.stdout)


def docker_disk_image_stats() -> dict[str, int | None]:
    stats: dict[str, int | None] = {"logical_bytes": None, "allocated_bytes": None}
    if sys.platform != "darwin":
        return stats
    path = Path.home() / "Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw"
    try:
        stat = path.stat()
        stats.update({"logical_bytes": stat.st_size, "allocated_bytes": stat.st_blocks * 512})
    except OSError:
        pass
    return stats


def command(args: list[str], *, check: bool = True, **kwargs: Any) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **kwargs)
    if check and result.returncode:
        raise RunError(f"command failed ({result.returncode}): {' '.join(args)}\n{result.stdout[-5000:]}")
    return result


def percentile(samples: list[float], p: float) -> float | None:
    if not samples:
        return None
    ordered = sorted(samples)
    rank = max(0.0, min(1.0, p)) * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


def distribution(samples: list[float]) -> dict[str, float | int | None]:
    return {
        "samples": len(samples),
        "p50_ms": percentile(samples, 0.50),
        "p95_ms": percentile(samples, 0.95),
        "p99_ms": percentile(samples, 0.99),
        "max_ms": max(samples) if samples else None,
    }


def psql_command(host: str, port: int, sql: str, *, timeout: int = 3600, app: str = "ffavail-control") -> str:
    env = os.environ.copy()
    env.update({"PGPASSWORD": database_password(), "PGAPPNAME": app})
    result = command(
        ["psql", "-h", host, "-p", str(port), "-U", "postgres", "-d", "postgres", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-c", sql],
        env=env,
        timeout=timeout,
    )
    return result.stdout.strip()


def create_host_data_dir(requested: Path | None = None) -> Path:
    if requested is None:
        return Path(tempfile.mkdtemp(prefix="pgtrickle-ffavail-data-"))
    data_dir = requested.resolve()
    temp_root = Path(tempfile.gettempdir()).resolve()
    if data_dir.parent != temp_root or not data_dir.name.startswith("pgtrickle-ffavail-data-"):
        raise RunError("host data directory must be a new pgtrickle-ffavail-data-* child of the system temp directory")
    data_dir.mkdir()
    return data_dir


class PsqlSession:
    def __init__(self, host: str, port: int, app: str):
        env = os.environ.copy()
        env.update({"PGPASSWORD": database_password(), "PGAPPNAME": app})
        self.proc = subprocess.Popen(
            ["psql", "-h", host, "-p", str(port), "-U", "postgres", "-d", "postgres", "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            env=env,
        )

    def execute(self, sql: str) -> list[str]:
        if self.proc.poll() is not None:
            raise RunError("psql session exited before query execution")
        marker = f"__FFAVAIL_{uuid.uuid4().hex}__"
        assert self.proc.stdin is not None and self.proc.stdout is not None
        self.proc.stdin.write(sql.rstrip() + f"\n\\echo {marker}\n")
        self.proc.stdin.flush()
        output: list[str] = []
        while True:
            line = self.proc.stdout.readline()
            if not line:
                raise RunError("psql session ended before query completed: " + "\n".join(output[-20:]))
            if line.strip() == marker:
                return output
            output.append(line.rstrip("\n"))

    def close(self) -> None:
        if self.proc.poll() is None:
            try:
                assert self.proc.stdin is not None
                self.proc.stdin.write("\\q\n")
                self.proc.stdin.flush()
            except (BrokenPipeError, OSError):
                pass
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.terminate()
                self.proc.wait(timeout=5)


class LogTailer:
    def __init__(self, container: str, path: Path):
        self.file = path.open("wb")
        self.lock = threading.Lock()
        self.proc = subprocess.Popen(["docker", "logs", "-f", container], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.thread = threading.Thread(target=self._copy, daemon=True)
        self.thread.start()

    def _copy(self) -> None:
        assert self.proc.stdout is not None
        while chunk := self.proc.stdout.readline():
            with self.lock:
                self.file.write(chunk)
                self.file.flush()

    def offset(self) -> int:
        with self.lock:
            self.file.flush()
            return self.file.tell()

    def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=5)
        self.thread.join(timeout=5)
        self.file.close()


class HostDiskSampler:
    def __init__(self, data_dir: Path, output: Path) -> None:
        self.data_dir = data_dir
        self.output = output
        self.stop_event = threading.Event()
        self._write_sample()
        self.thread = threading.Thread(target=self._sample, daemon=True)
        self.thread.start()

    def _write_sample(self) -> None:
        usage = shutil.disk_usage(self.data_dir)
        with self.output.open("a", encoding="utf-8") as sample_file:
            sample_file.write(json.dumps({
                "sampled_at": utc_now(), "free_bytes": usage.free, "total_bytes": usage.total,
            }) + "\n")

    def _sample(self) -> None:
        while not self.stop_event.is_set():
            self.stop_event.wait(2)
            if not self.stop_event.is_set():
                self._write_sample()

    def close(self) -> None:
        self.stop_event.set()
        self.thread.join(timeout=2)


def columns() -> list[tuple[str, str]]:
    base = [
        ("fa_nr_src", "integer NOT NULL"),
        ("satz_id", "bigint NOT NULL"),
        ("erst_ae_dat", "integer NOT NULL"),
        ("satz_art", "smallint NOT NULL"),
        ("kto_nr", "integer NOT NULL"),
        ("stat_menge", "numeric(12,2) NOT NULL"),
        ("ges_wert", "numeric(14,2) NOT NULL"),
        ("konto_roh", "text NOT NULL"),
        ("ingested_at", "timestamptz NOT NULL"),
    ]
    result = base + [(f"payload_{i:03d}", "text NOT NULL") for i in range(1, PAYLOADS + 1)]
    assert len(result) == 61, f"expected the original 61-column topology, got {len(result)}"
    return result


def select_expressions(alias: str, *, generated: bool = False, source_schema: str = "ffsrc") -> str:
    if generated:
        values = [
            f"(1 + g % 500)::integer",
            f"nextval('{source_schema}.write_seq')::bigint",
            "20200101 + (g % 365)",
            "(g % 8)::smallint",
            "g % 200000",
            "(g % 100000)::numeric / 100",
            "(g % 1000000)::numeric / 100",
            "lpad((g % 1000)::text, 3, '0') || E'\\t '",
            "clock_timestamp()",
        ]
        values.extend(f"lpad(((g + {i}) % 1000)::text, 3, '0')" for i in range(1, PAYLOADS + 1))
        return ",\n       ".join(values)
    raw = [
        f"{alias}.fa_nr_src::bigint AS fa_nr_src",
        f"{alias}.satz_id",
        f"{alias}.erst_ae_dat::bigint AS erst_ae_dat",
        f"{alias}.satz_art",
        f"{alias}.kto_nr",
        f"{alias}.stat_menge",
        f"{alias}.ges_wert",
        f"rtrim(translate({alias}.konto_roh, E'\\t\\n\\r', '   ')) AS konto_roh",
        f"{alias}.ingested_at",
    ]
    raw.extend(
        f"rtrim(translate({alias}.payload_{i:03d}, E'\\t\\n\\r', '   ')) AS payload_{i:03d}"
        for i in range(1, PAYLOADS + 1)
    )
    return ",\n       ".join(raw)


def make_silver_query(src_schema: str, *, source_a: str | None = None, source_b: str | None = None,
                      cte_prefix: str = "") -> str:
    source_a = source_a or f"{src_schema}.erp_sales_a"
    source_b = source_b or f"{src_schema}.erp_sales_b"
    return (
        cte_prefix + "SELECT /* ffavail:silver-union */ " + select_expressions("a") + f"\n  FROM {source_a} a\nUNION ALL\n"
        "SELECT /* ffavail:silver-union */ " + select_expressions("b") + f"\n  FROM {source_b} b"
    )


def make_gold_query(silver_schema: str, silver_name: str = "umsatzstatistik") -> str:
    return f"""SELECT /* ffavail:gold-sum-count */ u.fa_nr_src, u.erst_ae_dat / 100 AS jahrmonat,
       u.satz_art, u.kto_nr, sum(u.stat_menge) AS menge,
       sum(CASE WHEN u.satz_art = 4 THEN -u.ges_wert ELSE u.ges_wert END) AS wert,
       count(*) AS saetze
  FROM (SELECT fa_nr_src, erst_ae_dat, satz_art, kto_nr, stat_menge, ges_wert
          FROM {silver_schema}.{silver_name}) u
 GROUP BY u.fa_nr_src, u.erst_ae_dat / 100, u.satz_art, u.kto_nr"""


def generated_load_sql(table: str, count: int, id_offset: int = 0,
                       load_timestamp: str = "2026-01-01 00:00:00+00") -> str:
    names = ", ".join(name for name, _ in columns())
    vals = select_expressions("", generated=True).replace("nextval('ffsrc.write_seq')::bigint", f"({id_offset} + g)::bigint")
    vals = vals.replace("clock_timestamp()", f"TIMESTAMPTZ '{load_timestamp}'")
    return f"INSERT INTO {table} ({names}) SELECT {vals} FROM generate_series(1, {count}) AS g"


def initialize_sql(run: int, total_rows: int, load_timestamp: str) -> str:
    a_rows = total_rows * 92 // 100
    b_rows = total_rows - a_rows
    src, silver, gold, other = f"ffsrc_{run}", f"silver_{run}", f"gold_{run}", f"other_{run}"
    coldefs = ",\n  ".join(f"{name} {kind}" for name, kind in columns())
    silver_query = make_silver_query(src)
    gold_query = make_gold_query(silver)
    return f"""CREATE EXTENSION IF NOT EXISTS pg_trickle;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE SCHEMA {src}; CREATE SCHEMA {silver}; CREATE SCHEMA {gold}; CREATE SCHEMA {other};
CREATE SCHEMA IF NOT EXISTS ffavail;
CREATE TABLE IF NOT EXISTS ffavail.lock_samples (
  run_id integer, sampled_at timestamptz, application_name text, pid integer,
  backend_type text,
  wait_event_type text, wait_event text, locktype text, relation_name text,
  mode text, granted boolean, blockers integer[], blocker_processes jsonb,
  shadow_phase text);
CREATE TABLE IF NOT EXISTS ffavail.resource_samples (
  run_id integer, sampled_at timestamptz, database_bytes bigint, wal_bytes bigint,
  wal_files_bytes bigint, pinned_buffer_bytes bigint, pinned_buffer_rows bigint, pin_relation_bytes bigint,
  temp_files bigint, temp_bytes bigint, temp_dir_bytes bigint,
  source_max_at timestamptz, silver_max_at timestamptz, gold_last_refresh timestamptz,
  other_refresh_count bigint, other_last_refresh timestamptz);
CREATE TABLE {src}.erp_sales_a ({coldefs}, PRIMARY KEY (satz_id));
CREATE TABLE {src}.erp_sales_b ({coldefs}, PRIMARY KEY (satz_id));
CREATE SEQUENCE {src}.write_seq START WITH {total_rows + 1};
{generated_load_sql(f'{src}.erp_sales_a', a_rows, load_timestamp=load_timestamp)};
{generated_load_sql(f'{src}.erp_sales_b', b_rows, a_rows, load_timestamp)};
-- Anchor MAX(ingested_at) at setup completion for meaningful freshness samples.
UPDATE {src}.erp_sales_a SET ingested_at = clock_timestamp() WHERE satz_id = {a_rows};
UPDATE {src}.erp_sales_b SET ingested_at = clock_timestamp() WHERE satz_id = {total_rows};
ANALYZE {src}.erp_sales_a; ANALYZE {src}.erp_sales_b;
SELECT pgtrickle.create_stream_table(name => '{silver}.umsatzstatistik', query => $$ {silver_query} $$,
  schedule => '7d', refresh_mode => 'DIFFERENTIAL');
SELECT pgtrickle.create_stream_table(name => '{gold}.umsatz_kunde_monat', query => $$ {gold_query} $$,
  schedule => '7d', refresh_mode => 'DIFFERENTIAL');
CREATE TABLE {other}.source (id bigserial PRIMARY KEY, k integer NOT NULL, v bigint NOT NULL, ingested_at timestamptz NOT NULL DEFAULT clock_timestamp());
INSERT INTO {other}.source (k, v) SELECT g % 1000, g FROM generate_series(1, 10000) g;
SELECT pgtrickle.create_stream_table(name => '{other}.other_st',
  query => $$ SELECT id, k, v FROM {other}.source $$, schedule => '1s', refresh_mode => 'DIFFERENTIAL');
"""


def create_metric_functions(run: int) -> str:
    return f"""CREATE OR REPLACE FUNCTION ffavail.pin_usage()
RETURNS TABLE(buffer_bytes bigint, buffer_rows bigint, relation_bytes bigint) LANGUAGE plpgsql AS $$
DECLARE b record; s record; source_oid oid; buffer_name text; stable_name text;
        bytes_one bigint; rows_one bigint; rel_bytes_one bigint;
BEGIN
  buffer_bytes := 0; buffer_rows := 0; relation_bytes := 0;
  FOR b IN SELECT pin_frontier FROM pgtrickle.pgt_shadow_builds
            WHERE pgt_schema = 'silver_{run}' AND pgt_name = 'umsatzstatistik'
              AND pin_frontier IS NOT NULL LOOP
    FOR s IN SELECT key, value FROM jsonb_each(b.pin_frontier->'sources') LOOP
      IF s.key ~ '^[0-9]+$' THEN
        source_oid := s.key::oid;
        SELECT source_stable_name INTO stable_name FROM pgtrickle.pgt_change_tracking WHERE source_relid = source_oid;
        IF stable_name IS NULL THEN CONTINUE; END IF;
        buffer_name := format('%I.%I', 'pgtrickle_changes', 'changes_' || stable_name);
      ELSIF s.key ~ '^pgt_[0-9]+$' THEN
        buffer_name := format('%I.%I', 'pgtrickle_changes', 'changes_pgt_' || substring(s.key FROM 5));
      ELSE CONTINUE;
      END IF;
      IF to_regclass(buffer_name) IS NULL OR s.value->>'lsn' IS NULL THEN CONTINUE; END IF;
      EXECUTE format('SELECT greatest(coalesce(n_live_tup, 0), 0)::bigint,
                             pg_relation_size(relid), pg_total_relation_size(relid)
                        FROM pg_stat_all_tables WHERE relid = %L::regclass', buffer_name)
        INTO rows_one, bytes_one, rel_bytes_one;
      buffer_bytes := buffer_bytes + coalesce(bytes_one, 0);
      buffer_rows := buffer_rows + coalesce(rows_one, 0);
      relation_bytes := relation_bytes + coalesce(rel_bytes_one, 0);
    END LOOP;
  END LOOP;
  RETURN NEXT;
END $$;

CREATE OR REPLACE FUNCTION ffavail.sample_resources(p_run integer)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE p record; src_max timestamptz; silver_max timestamptz; gold_refresh timestamptz;
        other_refresh_count bigint; other_refresh timestamptz;
BEGIN
  SELECT max(CASE WHEN state = 'idle' THEN state_change ELSE query_start END)
    INTO src_max
    FROM pg_stat_activity
   WHERE datname = current_database() AND application_name = 'ffavail-writer';
  SELECT data_timestamp INTO silver_max FROM pgtrickle.pgt_stream_tables
   WHERE pgt_schema = 'silver_{run}' AND pgt_name = 'umsatzstatistik';
  SELECT last_refresh_at INTO gold_refresh FROM pgtrickle.pgt_stream_tables
   WHERE pgt_schema = 'gold_{run}' AND pgt_name = 'umsatz_kunde_monat';
  SELECT last_refresh_at INTO other_refresh FROM pgtrickle.pgt_stream_tables
   WHERE pgt_schema = 'other_{run}' AND pgt_name = 'other_st';
  SELECT count(*) INTO other_refresh_count FROM pgtrickle.pgt_refresh_history h
    JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
   WHERE s.pgt_schema = 'other_{run}' AND s.pgt_name = 'other_st'
     AND h.status = 'COMPLETED';
  SELECT * INTO p FROM ffavail.pin_usage();
  INSERT INTO ffavail.resource_samples
  SELECT p_run, clock_timestamp(), pg_database_size(current_database()),
         (SELECT wal_bytes FROM pg_stat_wal),
         coalesce((SELECT sum(size) FROM pg_ls_waldir()), 0),
         p.buffer_bytes, p.buffer_rows, p.relation_bytes,
         (SELECT temp_files FROM pg_stat_database WHERE datname = current_database()),
         (SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()),
         coalesce((SELECT sum(size) FROM pg_ls_tmpdir()), 0),
         src_max, silver_max, gold_refresh,
         other_refresh_count, other_refresh;
END $$;
"""


def write_workload_files(directory: Path, run: int) -> dict[str, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    src, silver, gold, other = f"ffsrc_{run}", f"silver_{run}", f"gold_{run}", f"other_{run}"
    names = ", ".join(name for name, _ in columns())
    insert_values = select_expressions("", generated=True, source_schema=src)
    scripts = {
        "writer_insert.sql": f"""SET application_name = 'ffavail-writer';
SET log_min_duration_statement = 0;
SET auto_explain.log_min_duration = -1;
\\set batch_size random(:batch_min, :batch_max)
INSERT INTO {src}.erp_sales_a ({names})
SELECT {insert_values} FROM generate_series(1, :batch_size) AS g;
""",
        "writer_mixed.sql": f"""SET application_name = 'ffavail-writer';
SET log_min_duration_statement = 0;
SET auto_explain.log_min_duration = -1;
\\set batch_size random(:batch_min, :batch_max)
\\set update_id random(1, :a_rows)
\\set delete_id random(1, :a_rows)
INSERT INTO {src}.erp_sales_a ({names})
SELECT {insert_values} FROM generate_series(1, :batch_size) AS g;
UPDATE {src}.erp_sales_a SET stat_menge = stat_menge + 0.01,
  ges_wert = ges_wert + 0.01, ingested_at = clock_timestamp() WHERE satz_id = :update_id;
DELETE FROM {src}.erp_sales_a WHERE satz_id = :delete_id;
""",
        "reader_silver.sql": f"""SET application_name = 'ffavail-reader-silver';
SET auto_explain.log_min_duration = -1;
\\set rowkey random(1, :rows)
\\set company random(1, 500)
\\set day random(20200101, 20200400)
SELECT satz_id, stat_menge FROM {silver}.umsatzstatistik WHERE satz_id = :rowkey;
SELECT sum(ges_wert) FROM {silver}.umsatzstatistik
 WHERE fa_nr_src = :company AND erst_ae_dat BETWEEN :day AND :day + 31;
""",
        "reader_gold.sql": f"""SET application_name = 'ffavail-reader-gold';
SET auto_explain.log_min_duration = -1;
\\set company random(1, 500)
\\set month random(202001, 202012)
\\set account random(0, 199999)
\\set kind random(0, 7)
SELECT * FROM {gold}.umsatz_kunde_monat
 WHERE fa_nr_src = :company AND jahrmonat = :month AND kto_nr = :account AND satz_art = :kind;
SELECT sum(wert) FROM {gold}.umsatz_kunde_monat
 WHERE fa_nr_src = :company AND jahrmonat BETWEEN :month AND :month + 2;
""",
        "other_writer.sql": f"""SET application_name = 'ffavail-other-writer';
SET log_min_duration_statement = 0;
SET auto_explain.log_min_duration = -1;
INSERT INTO {other}.source (k, v) VALUES ((random() * 1000)::integer, (random() * 1000000)::bigint);
""",
        "lock_sampler.sql": f"""SET auto_explain.log_min_duration = -1;
INSERT INTO ffavail.lock_samples
SELECT :run_id, statement_timestamp(), a.application_name, a.pid, a.backend_type,
       a.wait_event_type, a.wait_event, l.locktype,
       CASE WHEN c.oid IS NULL THEN NULL ELSE format('%I.%I', n.nspname, c.relname) END,
       l.mode, l.granted, pg_blocking_pids(a.pid),
       coalesce((SELECT json_agg(json_build_object(
                   'pid', b.pid, 'application_name', b.application_name,
                   'backend_type', b.backend_type,
                   'shadow_build_id', sb.build_id,
                   'shadow_phase', sb.state) ORDER BY b.pid)
                   FROM unnest(pg_blocking_pids(a.pid)) AS blocker(pid)
                   JOIN pg_stat_activity b ON b.pid = blocker.pid
                   LEFT JOIN LATERAL (
                     SELECT active.build_id, active.state
                       FROM pgtrickle.pgt_shadow_builds active
                      WHERE active.pgt_id = (
                          SELECT st.pgt_id FROM pgtrickle.pgt_stream_tables st
                           WHERE st.pgt_schema = '{silver}' AND st.pgt_name = 'umsatzstatistik')
                        AND active.state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'ABORTED')
                        AND blocker.pid IN (active.worker_pid, active.helper_pid)
                      ORDER BY active.build_id DESC LIMIT 1
                   ) sb ON true), '[]'::json),
       (SELECT sb.state FROM pgtrickle.pgt_shadow_builds sb
          JOIN pgtrickle.pgt_stream_tables st USING (pgt_id)
         WHERE st.pgt_schema = '{silver}' AND st.pgt_name = 'umsatzstatistik'
           AND sb.state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
         ORDER BY sb.build_id DESC LIMIT 1)
  FROM pg_stat_activity a
  LEFT JOIN pg_locks l ON l.pid = a.pid AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  LEFT JOIN pg_class c ON c.oid = l.relation
  LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE a.datname = current_database() AND a.pid <> pg_backend_pid()
   AND (a.wait_event_type = 'Lock' OR l.relation IN
       ('{src}.erp_sales_a'::regclass, '{src}.erp_sales_b'::regclass,
        '{silver}.umsatzstatistik'::regclass, '{gold}.umsatz_kunde_monat'::regclass));
""",
        "resource_sampler.sql": """SET application_name = 'ffavail-resource-sampler';
SET max_parallel_workers_per_gather = 0;
SET auto_explain.log_min_duration = -1;
SELECT ffavail.sample_resources(:run_id);
""",
        "cycle_writer.sql": f"""SET application_name = 'ffavail-cycle-writer';
SET auto_explain.log_min_duration = -1;
\\set batch_size 1000
INSERT INTO {src}.erp_sales_a ({names})
SELECT {insert_values} FROM generate_series(1, :batch_size) AS g;
""",
    }
    paths: dict[str, Path] = {}
    for name, content in scripts.items():
        path = directory / name
        path.write_text(content, encoding="utf-8")
        paths[name] = path
    return paths


class Workloads:
    def __init__(self) -> None:
        self.procs: dict[str, tuple[subprocess.Popen[bytes], Any]] = {}

    def start(self, name: str, args: list[str], log: Path, env: dict[str, str]) -> None:
        output = log.open("wb")
        proc = subprocess.Popen(args, stdout=output, stderr=subprocess.STDOUT, env=env)
        self.procs[name] = (proc, output)

    def stop(self, name: str) -> None:
        item = self.procs.pop(name, None)
        if item is None:
            return
        proc, output = item
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        output.close()

    def stop_all(self) -> None:
        for name in list(self.procs):
            self.stop(name)


def pgbench_args(host: str, port: int, script: Path, prefix: Path, *, clients: int,
                 duration: int, rate: float | None = None, seed: int,
                 variables: dict[str, str]) -> list[str]:
    args = ["pgbench", "-h", host, "-p", str(port), "-U", "postgres", "-d", "postgres",
            "-n", "-c", str(clients), "-j", str(clients), "-T", str(duration),
            "--random-seed", str(seed), "-l", "--log-prefix", str(prefix), "-f", str(script)]
    if rate is not None:
        args += ["-R", str(rate)]
    for key, value in variables.items():
        args += ["-D", f"{key}={value}"]
    return args


def workload_env() -> dict[str, str]:
    env = os.environ.copy()
    env.update({"PGPASSWORD": database_password(), "PGAPPNAME": "ffavail-pgbench"})
    return env


def start_workloads(host: str, port: int, script_paths: dict[str, Path], output: Path,
                    *, run: int, rows: int, mode: str, seed: int, timeout: int,
                    writer_clients: int, reader_clients: int, batch_min: int, batch_max: int) -> Workloads:
    jobs = Workloads()
    env = workload_env()
    common = {"run_id": str(run), "rows": str(rows), "a_rows": str(rows * 92 // 100),
              "batch_min": str(batch_min), "batch_max": str(batch_max)}
    writer_script = script_paths["writer_insert.sql" if mode == "insert" else "writer_mixed.sql"]
    specs = [
        ("writer", writer_script, writer_clients, SOURCE_WRITER_RATE, seed),
        ("reader_silver", script_paths["reader_silver.sql"], reader_clients, None, seed + 1),
        ("reader_gold", script_paths["reader_gold.sql"], max(1, reader_clients // 2), None, seed + 2),
        ("other_writer", script_paths["other_writer.sql"], 1, OTHER_WRITER_RATE, seed + 3),
        ("lock_sampler", script_paths["lock_sampler.sql"], 1, 10.0, seed + 4),
        ("resource_sampler", script_paths["resource_sampler.sql"], 1, 0.1, seed + 5),
    ]
    for name, script, clients, rate, job_seed in specs:
        log_dir = output / "pgbench"
        log_dir.mkdir(parents=True, exist_ok=True)
        vars_for_job = common if name in {"writer", "lock_sampler", "resource_sampler"} else {"rows": str(rows)}
        jobs.start(name, pgbench_args(host, port, script, log_dir / name, clients=clients,
                                      duration=timeout, rate=rate, seed=job_seed,
                                      variables=vars_for_job), log_dir / f"{name}.stdout.log", env)
    return jobs


def wait_for_source_writer(host: str, port: int, run: int, initial_rows: int,
                           jobs: Workloads, timeout: int = 120) -> int:
    deadline = time.monotonic() + timeout
    query = f"SELECT EXISTS (SELECT 1 FROM ffsrc_{run}.erp_sales_a WHERE satz_id > {initial_rows})"
    while time.monotonic() < deadline:
        writer = jobs.procs.get("writer")
        if writer and writer[0].poll() is not None:
            raise RunError(f"source writer exited before committing; see {writer[1].name}")
        if psql_command(host, port, query) == "t":
            return int(psql_command(host, port, f"SELECT max(satz_id) FROM ffsrc_{run}.erp_sales_a"))
        time.sleep(1)
    raise RunError(f"source writer did not commit within {timeout}s for run {run}")


def wait_ready(host: str, port: int, timeout: int) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = command(["pg_isready", "-h", host, "-p", str(port), "-U", "postgres"], check=False)
        if result.returncode == 0:
            return
        time.sleep(2)
    raise RunError(f"PostgreSQL did not become ready within {timeout} seconds")


def wait_populated(host: str, port: int, schemas: list[str], timeout: int = 7200) -> None:
    wanted = ",".join("'" + schema + "'" for schema in schemas)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = psql_command(host, port, f"SELECT count(*) FILTER (WHERE is_populated)::text || '/' || count(*)::text FROM pgtrickle.pgt_stream_tables WHERE pgt_schema IN ({wanted})", timeout=60)
        try:
            populated, total = (int(part) for part in result.split("/"))
            if total == len(schemas) and populated == total:
                return
        except (ValueError, ZeroDivisionError):
            pass
        time.sleep(1)
    raise RunError(f"stream tables did not populate: {schemas}")


def setup_run(host: str, port: int, run: int, rows: int, workdir: Path, load_timestamp: str) -> dict[str, Any]:
    a_rows = rows * 92 // 100
    b_rows = rows - a_rows
    sql_path = workdir / "setup.sql"
    sql_path.write_text(initialize_sql(run, rows, load_timestamp) + create_metric_functions(run), encoding="utf-8")
    env = os.environ.copy()
    env.update({"PGPASSWORD": database_password(), "PGAPPNAME": f"ffavail-setup-{run}"})
    with sql_path.open("rb") as stream:
        result = subprocess.run(["psql", "-h", host, "-p", str(port), "-U", "postgres", "-d", "postgres", "-X", "-q", "-v", "ON_ERROR_STOP=1"],
                                stdin=stream, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                env=env, timeout=7200)
    if result.returncode:
        raise RunError(f"dataset setup failed for run {run}:\n{result.stdout.decode(errors='replace')[-5000:]}")
    wait_populated(host, port, [f"silver_{run}", f"gold_{run}", f"other_{run}"])
    src, silver, gold = f"ffsrc_{run}", f"silver_{run}", f"gold_{run}"
    psql_command(host, port, f"""CREATE INDEX silver_row_key_{run} ON {silver}.umsatzstatistik (satz_id);
CREATE INDEX silver_reporting_company_date_{run} ON {silver}.umsatzstatistik (fa_nr_src, erst_ae_dat);
CREATE INDEX silver_reporting_account_{run} ON {silver}.umsatzstatistik (kto_nr, satz_art);
CREATE INDEX silver_freshness_{run} ON {silver}.umsatzstatistik (ingested_at);
CREATE INDEX gold_reporting_{run} ON {gold}.umsatz_kunde_monat (fa_nr_src, jahrmonat, satz_art, kto_nr);
CREATE INDEX source_freshness_a_{run} ON {src}.erp_sales_a (ingested_at);
CREATE INDEX source_freshness_b_{run} ON {src}.erp_sales_b (ingested_at);
ANALYZE {silver}.umsatzstatistik; ANALYZE {gold}.umsatz_kunde_monat;
SELECT pg_stat_statements_reset();""", timeout=7200)
    topology = psql_command(host, port, f"""SELECT json_build_object(
      'silver', (SELECT pg_total_relation_size(pgt_relid) FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{silver}' AND pgt_name='umsatzstatistik'),
      'silver_pgt_id', (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{silver}' AND pgt_name='umsatzstatistik'),
      'gold', (SELECT pg_total_relation_size(pgt_relid) FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{gold}' AND pgt_name='umsatz_kunde_monat'),
      'gold_pgt_id', (SELECT pgt_id FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{gold}' AND pgt_name='umsatz_kunde_monat'),
      'silver_refresh_mode', (SELECT refresh_mode FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{silver}' AND pgt_name='umsatzstatistik'),
      'source_a', pg_total_relation_size('{src}.erp_sales_a'::regclass),
      'source_b', pg_total_relation_size('{src}.erp_sales_b'::regclass),
      'gold_consumers', (SELECT count(*) FROM pgtrickle.pgt_dependencies d JOIN pgtrickle.pgt_stream_tables s ON s.pgt_id=d.pgt_id WHERE d.source_relid=(SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{silver}' AND pgt_name='umsatzstatistik')),
      'gold_consumer_names', (SELECT coalesce(json_agg(s.pgt_schema || '.' || s.pgt_name ORDER BY s.pgt_schema,s.pgt_name),'[]'::json) FROM pgtrickle.pgt_dependencies d JOIN pgtrickle.pgt_stream_tables s ON s.pgt_id=d.pgt_id WHERE d.source_relid=(SELECT pgt_relid FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{silver}' AND pgt_name='umsatzstatistik')),
      'wal_bytes_start', (SELECT wal_bytes FROM pg_stat_wal),
      'strategy', current_setting('pg_trickle.full_refresh_strategy'),
      'pg_version', current_setting('server_version'))::text""")
    observed = json.loads(topology)
    observed["initial_rows"] = rows
    observed["source_a_rows"] = a_rows
    observed["source_b_rows"] = b_rows
    if observed["gold_consumers"] != 1 or observed["gold_consumer_names"] != [f"{gold}.umsatz_kunde_monat"]:
        raise RunError(f"silver must have only the deferred gold consumer: {observed['gold_consumer_names']}")
    if observed["silver_refresh_mode"] != "DIFFERENTIAL":
        raise RunError(f"silver must remain DIFFERENTIAL for the post-FULL cycle check: {observed['silver_refresh_mode']}")
    return observed


def status_row(host: str, port: int, build_id: int) -> dict[str, Any] | None:
    raw = psql_command(host, port, f"SELECT row_to_json(b)::text FROM pgtrickle.pgt_shadow_builds b WHERE build_id={build_id}", timeout=10)
    return json.loads(raw) if raw else None


def set_full_refresh_strategy(host: str, port: int, strategy: str) -> None:
    if strategy not in {"locked", "shadow_required"}:
        raise RunError(f"unsupported qualification strategy: {strategy}")
    psql_command(host, port, f"ALTER SYSTEM SET pg_trickle.full_refresh_strategy = '{strategy}'")
    psql_command(host, port, "SELECT pg_reload_conf()")
    actual = psql_command(host, port, "SELECT current_setting('pg_trickle.full_refresh_strategy')")
    if actual != strategy:
        raise RunError(f"expected full_refresh_strategy={strategy} after reload, got {actual}")


def verify_qualification_profile(
    host: str,
    port: int,
    max_diff_rows: int = DEFAULT_DIFF_IMAGE_LIMIT,
) -> tuple[dict[str, Any], str, dict[str, Any]]:
    raw = psql_command(host, port, """SELECT json_build_object(
      'profile', json_build_object(
        'default_strategy', current_setting('pg_trickle.full_refresh_strategy'),
        'max_concurrent_builds', current_setting('pg_trickle.shadow_max_concurrent_builds')::integer,
        'max_catchup_rounds', current_setting('pg_trickle.shadow_max_catchup_rounds')::integer,
        'max_no_progress_rounds', current_setting('pg_trickle.shadow_max_no_progress_rounds')::integer,
        'cutover_rows_threshold', current_setting('pg_trickle.shadow_catchup_cutover_rows')::integer,
        'cutover_lock_wait_ms', current_setting('pg_trickle.shadow_cutover_lock_wait_ms')::integer,
        'cutover_deadline_ms', current_setting('pg_trickle.shadow_cutover_deadline_ms')::integer,
        'max_build_duration_s', current_setting('pg_trickle.shadow_max_build_duration_s')::integer,
        'max_pin_buffer_bytes', pgtrickle._shadow_max_pin_buffer_bytes(),
        'max_diff_rows', current_setting('pg_trickle.shadow_max_diff_rows')::integer,
        'disk_headroom_factor', current_setting('pg_trickle.shadow_min_disk_headroom_factor')::numeric
      ),
      'pin_buffer_setting_text', current_setting('pg_trickle.shadow_max_pin_buffer_bytes'),
      'profile_sources', json_build_object(
        'max_catchup_rounds', (SELECT source FROM pg_settings WHERE name = 'pg_trickle.shadow_max_catchup_rounds'),
        'max_build_duration_s', (SELECT source FROM pg_settings WHERE name = 'pg_trickle.shadow_max_build_duration_s'),
        'max_pin_buffer_bytes', (SELECT source FROM pg_settings WHERE name = 'pg_trickle.shadow_max_pin_buffer_bytes'),
        'max_diff_rows', (SELECT source FROM pg_settings WHERE name = 'pg_trickle.shadow_max_diff_rows')
      )
    )::text""")
    try:
        observed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RunError(f"qualification profile response is invalid JSON: {exc}") from exc
    return validate_qualification_profile(observed, max_diff_rows)


def validate_qualification_profile(
    observed: Any,
    expected_diff_rows: int = DEFAULT_DIFF_IMAGE_LIMIT,
) -> tuple[dict[str, Any], str, dict[str, Any]]:
    if not isinstance(observed, dict):
        raise RunError("qualification profile response is missing or invalid")
    profile = observed.get("profile")
    display = observed.get("pin_buffer_setting_text")
    sources = observed.get("profile_sources")
    if (not isinstance(profile, dict) or type(display) is not str or not display
            or not isinstance(sources, dict)):
        raise RunError("qualification profile or pin-buffer diagnostic is missing or invalid")
    pin_bytes = profile.get("max_pin_buffer_bytes")
    if type(pin_bytes) is not int:
        raise RunError("effective pin-buffer byte limit is missing or is not an integer")
    if pin_bytes > PIN_BUFFER_LIMIT_BYTES:
        raise RunError(f"effective pin-buffer byte limit {pin_bytes} exceeds {PIN_BUFFER_LIMIT_BYTES}")
    expected_sources = {
        "max_catchup_rounds": "command line", "max_build_duration_s": "command line",
        "max_pin_buffer_bytes": "command line", "max_diff_rows": "command line",
    }
    if sources != expected_sources:
        raise RunError(f"qualification setting sources mismatch: expected {expected_sources}, observed {sources}")
    expected_profile = {**QUALIFICATION_PROFILE, "max_diff_rows": expected_diff_rows}
    if profile != expected_profile:
        raise RunError(f"qualification profile mismatch: expected {expected_profile}, observed {profile}")
    return profile, display, sources


def verify_qualification_startup_profile(
    host: str,
    port: int,
    startup_settings: tuple[str, ...] = QUALIFICATION_STARTUP_SETTINGS,
) -> dict[str, Any]:
    names = [item.partition("=")[0] for item in startup_settings]
    names_sql = ", ".join("'" + name.replace("'", "''") + "'" for name in names)
    raw = psql_command(host, port, f"""SELECT json_build_object(
      'settings', json_build_object(
        'shared_preload_libraries', current_setting('shared_preload_libraries'),
        'wal_level', current_setting('wal_level'),
        'max_worker_processes', current_setting('max_worker_processes')::integer,
        'max_parallel_workers', current_setting('max_parallel_workers')::integer,
        'max_parallel_workers_per_gather', current_setting('max_parallel_workers_per_gather')::integer,
        'shared_buffers_bytes', pg_size_bytes(current_setting('shared_buffers')),
        'work_mem_bytes', pg_size_bytes(current_setting('work_mem')),
        'maintenance_work_mem_bytes', pg_size_bytes(current_setting('maintenance_work_mem')),
        'max_wal_size_bytes', pg_size_bytes(current_setting('max_wal_size')),
        'delta_work_mem_mb', current_setting('pg_trickle.delta_work_mem')::integer,
        'track_io_timing', current_setting('track_io_timing')::boolean,
        'track_wal_io_timing', current_setting('track_wal_io_timing')::boolean,
        'pg_stat_statements_track', current_setting('pg_stat_statements.track'),
        'pg_stat_statements_max', current_setting('pg_stat_statements.max')::integer,
        'cdc_trigger_mode', current_setting('pg_trickle.cdc_trigger_mode'),
        'parallel_refresh_mode', current_setting('pg_trickle.parallel_refresh_mode')::boolean,
        'planner_aggressive', current_setting('pg_trickle.planner_aggressive')::boolean,
        'scheduler_interval_ms', current_setting('pg_trickle.scheduler_interval_ms')::integer,
        'min_schedule_seconds', current_setting('pg_trickle.min_schedule_seconds')::integer,
        'shadow_snapshot_lock_wait_ms', current_setting('pg_trickle.shadow_snapshot_lock_wait_ms')::integer,
        'shadow_snapshot_deadline_ms', current_setting('pg_trickle.shadow_snapshot_deadline_ms')::integer,
        'auto_explain_log_min_duration_ms', (SELECT setting::integer FROM pg_settings WHERE name = 'auto_explain.log_min_duration'),
        'auto_explain_log_analyze', current_setting('auto_explain.log_analyze')::boolean,
        'auto_explain_log_buffers', current_setting('auto_explain.log_buffers')::boolean,
        'auto_explain_log_nested_statements', current_setting('auto_explain.log_nested_statements')::boolean,
        'auto_explain_log_format', current_setting('auto_explain.log_format'),
        'timezone', current_setting('timezone'),
        'log_lock_waits', current_setting('log_lock_waits')::boolean,
        'deadlock_timeout_ms', (SELECT setting::integer FROM pg_settings WHERE name = 'deadlock_timeout'),
        'log_line_prefix', current_setting('log_line_prefix')
      ),
      'sources', (SELECT json_object_agg(lower(name), source) FROM pg_settings WHERE lower(name) = ANY(ARRAY[{names_sql}]::text[])),
      'time_units', json_build_object(
        'auto_explain.log_min_duration', (SELECT unit FROM pg_settings WHERE name = 'auto_explain.log_min_duration'),
        'deadlock_timeout', (SELECT unit FROM pg_settings WHERE name = 'deadlock_timeout')
      )
    )::text""")
    try:
        observed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RunError(f"PostgreSQL startup profile response is invalid JSON: {exc}") from exc
    return validate_qualification_startup_profile(observed, names)


def validate_qualification_startup_profile(observed: Any, names: list[str] | None = None) -> dict[str, Any]:
    if not isinstance(observed, dict):
        raise RunError("PostgreSQL startup profile response is missing or invalid")
    names = names or [item.partition("=")[0] for item in QUALIFICATION_STARTUP_SETTINGS]
    settings = observed.get("settings")
    expected_sources = {name: "command line" for name in names}
    sources = observed.get("sources")
    if settings != QUALIFICATION_STARTUP_PROFILE:
        raise RunError(
            f"PostgreSQL startup profile mismatch: expected {QUALIFICATION_STARTUP_PROFILE}, observed {settings}"
        )
    if sources != expected_sources:
        raise RunError(f"PostgreSQL startup setting sources mismatch: expected command line, observed {sources}")
    if observed.get("time_units") != {"auto_explain.log_min_duration": "ms", "deadlock_timeout": "ms"}:
        raise RunError(f"PostgreSQL startup time units mismatch: {observed.get('time_units')}")
    return settings


def validate_wal_retention_profile(observed: Any) -> dict[str, Any]:
    if not isinstance(observed, dict):
        raise RunError("WAL retention profile is missing or invalid")
    expected = {
        "wal_level": "logical",
        "wal_keep_size_bytes": 0,
        "archive_mode": "off",
        "archive_command_configured": False,
        "archive_library_configured": False,
        "replication_slot_count": 0,
        "max_wal_size_bytes": 4 * 1024**3,
        "min_wal_size_bytes": 80 * 1024**2,
        "checkpoint_timeout_seconds": 300,
        "checkpoint_completion_target": 0.9,
    }
    differences = {
        key: {"expected": value, "observed": observed.get(key)}
        for key, value in expected.items()
        if observed.get(key) != value
    }
    if differences:
        raise RunError(f"unexpected WAL retention or checkpoint profile: {differences}")
    slot_limit = observed.get("max_slot_wal_keep_size")
    if not isinstance(slot_limit, str) or not slot_limit:
        raise RunError("max_slot_wal_keep_size was not captured")
    observed["max_slot_wal_keep_size_unbounded"] = slot_limit == "-1"
    observed["verified"] = True
    return observed


def verify_wal_retention_profile(host: str, port: int) -> dict[str, Any]:
    raw = psql_command(host, port, """SELECT json_build_object(
      'wal_level', current_setting('wal_level'),
      'wal_keep_size_bytes', pg_size_bytes(current_setting('wal_keep_size')),
      'max_slot_wal_keep_size', current_setting('max_slot_wal_keep_size'),
      'archive_mode', current_setting('archive_mode'),
      'archive_command_configured', NULLIF(current_setting('archive_command'), '') IS NOT NULL
        AND current_setting('archive_command') <> '(disabled)',
      'archive_library_configured', NULLIF(current_setting('archive_library', true), '') IS NOT NULL,
      'replication_slot_count', (SELECT count(*) FROM pg_replication_slots)::integer,
      'active_replication_slot_count', (SELECT count(*) FROM pg_replication_slots WHERE active)::integer,
      'max_wal_size_bytes', pg_size_bytes(current_setting('max_wal_size')),
      'min_wal_size_bytes', pg_size_bytes(current_setting('min_wal_size')),
      'checkpoint_timeout_seconds', extract(epoch FROM current_setting('checkpoint_timeout')::interval)::integer,
      'checkpoint_completion_target', current_setting('checkpoint_completion_target')::numeric
    )::text""")
    try:
        return validate_wal_retention_profile(json.loads(raw))
    except json.JSONDecodeError as exc:
        raise RunError(f"WAL retention profile response is invalid JSON: {exc}") from exc


def postgres_log_epoch_us(line: str) -> int | None:
    match = re.match(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)?) UTC ", line)
    if not match:
        return None
    try:
        stamp = dt.datetime.fromisoformat(match.group(1)).replace(tzinfo=dt.timezone.utc)
        return int(stamp.timestamp() * 1_000_000)
    except (ValueError, OverflowError):
        return None


def add_writer_rate_metrics(telemetry: dict[str, Any], samples: list[tuple[int, float]],
                            mode: str, batch_min: int, batch_max: int) -> None:
    # Each mixed writer transaction inserts a batch, updates one row (D+I), and deletes one row (D).
    nominal_rows_per_tx = (batch_min + batch_max) / 2 + (3 if mode == "mixed" else 0)
    previous_frontier_us = telemetry.get("baseline_frontier_epoch_us")
    for round_metrics in telemetry["rounds"]:
        started = round_metrics.get("round_started_epoch_us")
        finished = round_metrics.get("round_finished_epoch_us")
        duration_us = finished - started if started is not None and finished is not None else 0
        cdc_window_us = (
            started - previous_frontier_us
            if started is not None and previous_frontier_us is not None else 0
        )
        if round_metrics.get("outcome") in {"progressed", "converged"}:
            round_metrics["cdc_window_ms"] = cdc_window_us / 1000 if cdc_window_us > 0 else None
            round_metrics["cdc_arrival_rows_per_second_estimate"] = (
                round_metrics.get("cdc_input_rows_estimate", 0) * 1_000_000 / cdc_window_us
                if cdc_window_us > 0 else None
            )
            if started is not None:
                previous_frontier_us = started
        completed = sum(
            started < started_at + latency_ms * 1000 <= finished
            for started_at, latency_ms in samples
        ) if duration_us > 0 else 0
        round_metrics["writer_transactions_committed_during_round"] = completed
        round_metrics["nominal_cdc_rows_per_writer_transaction"] = nominal_rows_per_tx
        round_metrics["incoming_cdc_rows_per_second_estimate"] = (
            completed * nominal_rows_per_tx * 1_000_000 / duration_us if duration_us else None
        )
        round_metrics["round_wall_cdc_input_rows_per_second_estimate"] = (
            round_metrics.get("cdc_input_rows_estimate", 0) * 1_000_000 / duration_us
            if duration_us else None
        )
    telemetry["incoming_rate_method"] = (
        "committed pgbench writer transactions timestamped within each round interval, "
        "multiplied by configured mean insert batch plus three CDC images in mixed mode "
        "(two for UPDATE and one for DELETE); workload estimate, not an exact CDC backlog delta"
    )


def parse_shadow_catchup_events(log_slice: bytes) -> dict[str, Any]:
    config: dict[str, Any] | None = None
    rounds: list[dict[str, Any]] = []
    aborts: list[dict[str, Any]] = []
    baseline_frontier_epoch_us: int | None = None
    for line in log_slice.decode("utf-8", errors="replace").splitlines():
        marker = next((name for name in (
            "SHADOW_CATCHUP_START ", "SHADOW_CATCHUP_ROUND ", "SHADOW_CATCHUP_ABORT "
        ) if name in line), None)
        if marker is None:
            continue
        fields = dict(item.split("=", 1) for item in line.split(marker, 1)[1].split() if "=" in item)
        parsed: dict[str, Any] = {}
        event_epoch_us = postgres_log_epoch_us(line)
        for key, value in fields.items():
            if value in {"true", "false"}:
                parsed[key] = value == "true"
            else:
                try:
                    parsed[key] = int(value)
                except ValueError:
                    parsed[key] = value
        if marker.startswith("SHADOW_CATCHUP_START"):
            baseline_ts = parsed.pop("baseline_frontier_ts", None)
            if isinstance(baseline_ts, str) and baseline_ts != "unknown":
                try:
                    if re.fullmatch(r"\d+Z", baseline_ts):
                        baseline_frontier_epoch_us = int(baseline_ts[:-1]) * 1_000_000
                    else:
                        baseline_frontier_epoch_us = int(
                            dt.datetime.fromisoformat(baseline_ts.replace("Z", "+00:00")).timestamp() * 1_000_000
                        )
                except (ValueError, OverflowError):
                    pass
            config = parsed
        elif marker.startswith("SHADOW_CATCHUP_ABORT"):
            parsed["event_epoch_us"] = event_epoch_us
            aborts.append(parsed)
        else:
            stage_ms = parsed.get("cdc_staging_ms", 0)
            apply_ms = parsed.get("shadow_apply_ms", 0)
            parsed["event_epoch_us"] = event_epoch_us
            parsed["round_finished_epoch_us"] = event_epoch_us
            parsed["round_started_epoch_us"] = (
                event_epoch_us - parsed.get("round_ms", 0) * 1000
                if event_epoch_us is not None else None
            )
            parsed["cdc_staged_rows_per_second"] = (
                parsed.get("cdc_input_rows_estimate", 0) * 1000 / stage_ms if stage_ms else None
            )
            parsed["shadow_apply_sql_rows_per_second"] = (
                parsed.get("applied_delta_rows", 0) * 1000 / apply_ms if apply_ms else None
            )
            round_ms = parsed.get("round_ms", 0)
            parsed["round_wall_applied_rows_per_second"] = (
                parsed.get("applied_delta_rows", 0) * 1000 / round_ms if round_ms else None
            )
            rounds.append(parsed)
    cutover_rows_threshold = config.get("cutover_rows_threshold", -1) if config else -1
    return {
        "worker_configuration": config,
        "baseline_frontier_epoch_us": baseline_frontier_epoch_us,
        "worker_configuration_verified": bool(config and config == {
            "build_id": config.get("build_id"), "generation": config.get("generation"),
            "max_rounds": QUALIFICATION_PROFILE["max_catchup_rounds"],
            "max_no_progress_rounds": QUALIFICATION_PROFILE["max_no_progress_rounds"],
            "max_build_duration_s": QUALIFICATION_PROFILE["max_build_duration_s"],
            "max_pin_buffer_bytes": QUALIFICATION_PROFILE["max_pin_buffer_bytes"],
            "cutover_rows_threshold": QUALIFICATION_PROFILE["cutover_rows_threshold"],
        }),
        "rounds": rounds,
        "throughput_metric_semantics": {
            "shadow_apply_sql_rows_per_second": (
                "applied_delta_rows divided by shadow_apply_ms; SQL shadow-mutation time only"
            ),
            "round_wall_applied_rows_per_second": (
                "applied_delta_rows divided by round_ms; one progress round wall time"
            ),
            "round_wall_cdc_input_rows_per_second_estimate": (
                "cdc_input_rows_estimate divided by round_ms; not a net backlog-drain rate"
            ),
            "incoming_cdc_rows_per_second_estimate": (
                "committed writer transactions in the round times configured nominal CDC rows "
                "per transaction, divided by round_ms"
            ),
            "cdc_arrival_rows_per_second_estimate": (
                "cdc_input_rows_estimate divided by the interval between applied frontier timestamps"
            ),
        },
        "abort_events": aborts,
        "round_count": len(rounds),
        "pending_probe_telemetry_complete": bool(rounds) and all(
            (
                item.get("outcome") in {"progressed", "converged"}
                and item.get("pending_probe_sampled") is True
                and type(item.get("pending_cdc_rows_capped")) is int
                and (
                    item.get("pending_saturated") is True
                    and item["pending_cdc_rows_capped"] == cutover_rows_threshold + 1
                    or item.get("pending_saturated") is False
                    and 0 <= item["pending_cdc_rows_capped"] <= cutover_rows_threshold
                )
            )
            or (
                item.get("outcome") == "held_back"
                and item.get("pending_probe_sampled") is False
                and item.get("pending_cdc_rows_capped") == -1
                and item.get("pending_saturated") is False
            )
            for item in rounds
        ),
        "applied_delta_rows_total": sum(item.get("applied_delta_rows", 0) for item in rounds),
        "cdc_input_rows_estimate_total": sum(item.get("cdc_input_rows_estimate", 0) for item in rounds),
        "pending_probe_semantics": "sampled rounds report a bounded count that saturates at cutover_rows_threshold + 1 and is not an exact backlog count; held_back rounds set pending_probe_sampled=false and pending_cdc_rows_capped=-1",
    }


def peak_catchup_pin_bytes(telemetry: dict[str, Any]) -> int:
    samples = telemetry.get("rounds", []) + telemetry.get("abort_events", [])
    return max((item.get("pinned_buffer_bytes", 0) for item in samples), default=0)


def run_shadow(host: str, port: int, schema: str, *, run: int, timeout: int,
               jobs: Workloads, output: Path, build_id_out: Path) -> dict[str, Any]:
    start = time.monotonic()
    started_epoch_us = time.time_ns() // 1000
    try:
        build_id = int(psql_command(host, port,
            f"SELECT pgtrickle.start_shadow_full_refresh('{schema}.umsatzstatistik')", timeout=60))
    except Exception as exc:
        jobs.stop_all()
        return {"state": "FAILED_TO_START", "error": str(exc), "elapsed_ms": round((time.monotonic() - start) * 1000),
                "started_epoch_us": started_epoch_us, "finished_epoch_us": time.time_ns() // 1000}
    build_id_out.write_text(str(build_id) + "\n", encoding="utf-8")
    status_path = output / "build-status.jsonl"
    writer_stopped = False
    sampled_count = 0
    catchup_probe: dict[str, Any] | None = None
    deadline = time.monotonic() + timeout
    next_pin_check = time.monotonic() + 10
    watchdog_reason: str | None = None
    state = "UNKNOWN"
    while time.monotonic() < deadline:
        try:
            row = status_row(host, port, build_id)
        except Exception as exc:
            watchdog_reason = f"external build watchdog could not verify shadow status: {exc}"
            break
        if row is None:
            time.sleep(0.2)
            continue
        row["sampled_at"] = utc_now()
        with status_path.open("a", encoding="utf-8") as status_file:
            status_file.write(json.dumps(row, default=str) + "\n")
        sampled_count += 1
        state = row["state"]
        if state == "BUILDING" and row.get("baseline_frontier") and catchup_probe is None:
            sql = f"UPDATE ffsrc_{run}.erp_sales_a SET stat_menge = stat_menge + 0.01, ges_wert = ges_wert + 0.01, ingested_at = clock_timestamp() WHERE satz_id = 1"
            try:
                result = psql_command(host, port, sql, timeout=30, app="ffavail-catchup-probe")
                catchup_probe = {"state": "COMMITTED", "after_baseline_frontier": True, "sql": sql, "result": result}
            except Exception as exc:
                catchup_probe = {"state": "FAILED", "after_baseline_frontier": True, "sql": sql, "error": str(exc)}
        if state in {"STAGING_DIFF", "CUTOVER", "COMPLETED"} and not writer_stopped:
            # Let catch-up observe committed writer changes, then stop new work.
            jobs.stop("writer")
            writer_stopped = True
        if state in TERMINAL:
            break
        if time.monotonic() >= next_pin_check:
            next_pin_check = time.monotonic() + 10
            try:
                pin_bytes = int(psql_command(host, port, "SELECT relation_bytes FROM ffavail.pin_usage()", timeout=10))
            except Exception as exc:
                watchdog_reason = f"external pin watchdog could not verify the pin budget: {exc}"
                break
            if pin_bytes > 16 * 1024 * 1024 * 1024:
                watchdog_reason = f"external pin watchdog observed {pin_bytes} bytes above 16 GiB"
                break
        time.sleep(0.2)
    if state not in TERMINAL:
        try:
            psql_command(host, port, f"SELECT pgtrickle.cancel_shadow_refresh('{schema}.umsatzstatistik')", timeout=30)
        except Exception:
            pass
        cancel_deadline = time.monotonic() + 60
        while time.monotonic() < cancel_deadline:
            row = status_row(host, port, build_id)
            if row:
                row["sampled_at"] = utc_now()
                with status_path.open("a", encoding="utf-8") as status_file:
                    status_file.write(json.dumps(row, default=str) + "\n")
                sampled_count += 1
                state = row["state"]
                if state in TERMINAL:
                    break
            time.sleep(0.5)
        if state not in TERMINAL:
            state = "TIMEOUT_ACTIVE"
    jobs.stop_all()
    latest = status_row(host, port, build_id) or {}
    return {"build_id": build_id, "state": state, "elapsed_ms": round((time.monotonic() - start) * 1000),
            "started_epoch_us": started_epoch_us, "finished_epoch_us": time.time_ns() // 1000,
            "latest": latest, "status_sample_count": sampled_count, "status_file": "build-status.jsonl",
            "watchdog_reason": watchdog_reason,
            "catchup_probe": catchup_probe or {"state": "NOT_EMITTED", "reason": "baseline frontier not observed during BUILDING"}}


def run_locked(host: str, port: int, schema: str, timeout: int) -> dict[str, Any]:
    session = PsqlSession(host, port, "ffavail-locked-full")
    started_epoch_us = time.time_ns() // 1000
    result: dict[str, Any] = {"state": "RUNNING", "started_epoch_us": started_epoch_us,
                              "full_refresh_request": "pgtrickle.reinitialize_stream_table and pgtrickle.refresh_stream_table in one transaction"}
    try:
        session.execute(f"BEGIN; SET application_name = 'ffavail-locked-full'; SET LOCAL statement_timeout = '{timeout}s';")
        prepare_begin = time.monotonic()
        session.execute(f"SELECT pgtrickle.reinitialize_stream_table('{schema}.umsatzstatistik');")
        state = session.execute(f"""SELECT needs_reinit::text || E'\\t' || refresh_mode
          FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{schema}' AND pgt_name='umsatzstatistik';""")
        if state != ["true\tDIFFERENTIAL"]:
            raise RunError(f"locked FULL preparation was not visible to the refresh transaction: {state}")
        prepare_ms = (time.monotonic() - prepare_begin) * 1000
        begin = time.monotonic()
        call = session.execute(f"SELECT pgtrickle.refresh_stream_table('{schema}.umsatzstatistik');")
        call_ms = (time.monotonic() - begin) * 1000
        if not any("FULL" in line.upper() for line in call) or any("DIFFERENTIAL" in line.upper() for line in call):
            raise RunError(f"locked refresh did not execute a FULL refresh: {call}")
        commit_begin = time.monotonic()
        commit = session.execute("COMMIT;")
        commit_ms = (time.monotonic() - commit_begin) * 1000
        result.update({"state": "COMPLETED", "preparation_ms": round(prepare_ms),
                       "refresh_call_ms": round(call_ms), "commit_ms": round(commit_ms),
                       "elapsed_ms": round(prepare_ms + call_ms + commit_ms), "output": call + commit})
    except Exception as exc:
        result.update({"state": "FAILED", "error": str(exc)})
        try:
            session.execute("ROLLBACK;")
        except Exception:
            pass
    finally:
        session.close()
        result["finished_epoch_us"] = time.time_ns() // 1000
    return result


def frontier_oracle_query(host: str, port: int, run: int) -> tuple[str, dict[str, Any], str]:
    src, silver, oracle = f"ffsrc_{run}", f"silver_{run}", f"oracle_{run}"
    metadata = json.loads(psql_command(host, port, f"""SELECT json_build_object(
      'frontier', s.frontier,
      'source_a_oid', '{src}.erp_sales_a'::regclass::oid,
      'source_b_oid', '{src}.erp_sales_b'::regclass::oid,
      'source_a_stable_name', a.source_stable_name,
      'source_b_stable_name', b.source_stable_name)
      FROM pgtrickle.pgt_stream_tables s
      JOIN pgtrickle.pgt_change_tracking a ON a.source_relid = '{src}.erp_sales_a'::regclass
      JOIN pgtrickle.pgt_change_tracking b ON b.source_relid = '{src}.erp_sales_b'::regclass
     WHERE s.pgt_schema='{silver}' AND s.pgt_name='umsatzstatistik'"""))
    sources = metadata["frontier"]["sources"]
    ctes: list[str] = []
    for letter, table, stable_key in [
        ("a", "erp_sales_a", "source_a"), ("b", "erp_sales_b", "source_b")
    ]:
        oid = str(metadata[f"{stable_key}_oid"])
        if oid not in sources or not sources[oid].get("lsn"):
            raise RunError(f"committed frontier does not contain source OID {oid}")
        lsn = sources[oid]["lsn"]
        if not re.fullmatch(r"[0-9A-Fa-f]+/[0-9A-Fa-f]+", lsn):
            raise RunError(f"invalid source frontier LSN for OID {oid}: {lsn!r}")
        stable_name = metadata[f"{stable_key}_stable_name"]
        if not re.fullmatch(r"[0-9a-f]{16}", stable_name):
            raise RunError(f"invalid CDC stable name for source OID {oid}: {stable_name!r}")
        ctes.append(frontier_source_cte(letter, src, table, stable_name, lsn))
    snapshot_sql = []
    for letter, cte in zip(("a", "b"), ctes):
        table = f"{oracle}.erp_sales_{letter}"
        snapshot_sql.append(f"CREATE TABLE {table} AS WITH {cte} SELECT * FROM frontier_source_{letter};")
        snapshot_sql.append(f"ALTER TABLE {table} ADD PRIMARY KEY (satz_id);")
        snapshot_sql.append(f"ANALYZE {table};")
    return make_silver_query(oracle), metadata, "\n".join(snapshot_sql)


def frontier_source_cte(letter: str, src: str, table: str, stable_name: str, lsn: str) -> str:
    buffer = f'pgtrickle_changes."changes_{stable_name}"'
    names = [name for name, _ in columns()]
    source_fields = ", ".join(f'base."{name}"' for name in names)
    event_fields = ", ".join(f'first_event."{name}" AS "{name}"' for name in names)
    event_source_fields = ", ".join(f'c."{name}"' for name in names)
    return f"""frontier_source_{letter} AS (
      SELECT {source_fields}
        FROM {src}.{table} base
       WHERE NOT EXISTS (
         SELECT 1 FROM {buffer} c
          WHERE c.satz_id = base.satz_id AND c.lsn > '{lsn}'::pg_lsn)
      UNION ALL
      SELECT {event_fields}
        FROM (
          SELECT DISTINCT ON (c.satz_id) c.action, {event_source_fields}
            FROM {buffer} c
           WHERE c.lsn > '{lsn}'::pg_lsn
           ORDER BY c.satz_id, c.lsn, c.change_id
        ) first_event
       WHERE first_event.action = 'D'
    )"""


def exact_diff_count_sql(left: str, right: str, columns_to_compare: list[str],
                         *, normalize_special: bool = True) -> str:
    def expression(alias: str, name: str) -> str:
        field = f'{alias}."{name}"'
        if normalize_special and name.startswith("__pgt_aux_special_"):
            return (f"CASE WHEN {field} IS NULL THEN NULL ELSE jsonb_build_object("
                    f"'finite', ({field}->>'finite')::numeric, "
                    f"'nan', ({field}->>'nan')::numeric, "
                    f"'pos', ({field}->>'pos')::numeric, "
                    f"'neg', ({field}->>'neg')::numeric) END")
        return field

    includes_row_id = "__pgt_row_id" in columns_to_compare
    compared = [name for name in columns_to_compare if name != "__pgt_row_id"]
    sql = f"""SELECT count(*) FROM {left} actual
      FULL OUTER JOIN {right} reference
        ON actual."__pgt_row_id" = reference.\"__pgt_row_id\""""
    if includes_row_id:
        sql += ' WHERE actual."__pgt_row_id" IS NULL OR reference."__pgt_row_id" IS NULL'
    if compared:
        left_fields = ", ".join(expression("actual", name) for name in compared)
        right_fields = ", ".join(expression("reference", name) for name in compared)
        row_diff = f"ROW({left_fields}) IS DISTINCT FROM ROW({right_fields})"
        if includes_row_id:
            sql += f" OR {row_diff}"
        else:
            sql += f' WHERE actual."__pgt_row_id" IS NOT NULL AND reference."__pgt_row_id" IS NOT NULL AND {row_diff}'
    return sql


def verify_exact_diff_comparator(host: str, port: int) -> None:
    sql = f"""CREATE TEMP TABLE ffavail_actual (__pgt_row_id int PRIMARY KEY, value text, n int);
CREATE TEMP TABLE ffavail_reference (__pgt_row_id int PRIMARY KEY, value text, n int);
CREATE TEMP TABLE ffavail_duplicate_ids (__pgt_row_id int);
INSERT INTO ffavail_actual VALUES (1, 'same', NULL), (2, 'changed', 2), (3, 'extra', 3);
INSERT INTO ffavail_reference VALUES (1, 'same', NULL), (2, 'same', 2), (4, 'missing', 4);
INSERT INTO ffavail_duplicate_ids VALUES (1), (1);
SELECT ({exact_diff_count_sql('ffavail_actual', 'ffavail_reference', ['__pgt_row_id', 'value', 'n'])})::text
    || E'\\t' || ({exact_diff_count_sql('ffavail_actual', 'ffavail_reference', ['__pgt_row_id'])})::text
    || E'\\t' || ({exact_diff_count_sql('ffavail_actual', 'ffavail_reference', ['value', 'n'])})::text
    || E'\\t' || EXISTS (SELECT 1 FROM ffavail_duplicate_ids GROUP BY __pgt_row_id HAVING count(*) > 1)::text"""
    result = psql_command(host, port, sql)
    if result != "3\t2\t1\ttrue":
        raise RunError(f"identity-joined exact oracle self-check failed: expected 3/2/1/duplicate-detected, got {result!r}")


def verify_frontier_source_reconstruction(host: str, port: int) -> dict[str, Any]:
    names = [name for name, _ in columns()]
    quoted_names = ", ".join(f'"{name}"' for name in names)
    definitions = ", ".join(f'"{name}" {kind}' for name, kind in columns())
    stable_name = uuid.uuid4().hex[:16]

    def values(satz_id: int, tag: str) -> str:
        row = [
            "1", str(satz_id), "20200101", "1", "100", "1.25", "2.50",
            f"'{tag}'", "TIMESTAMPTZ '2026-01-01 00:00:00+00'",
        ]
        row.extend(f"'{tag}_{index:03d}'" for index in range(1, PAYLOADS + 1))
        return "(" + ", ".join(row) + ")"

    current_rows = [(1, "base1"), (2, "new2"), (4, "insert4"),
                    (5, "latest5"), (6, "reinsert6"), (8, "at_frontier8")]
    expected_rows = [(1, "base1"), (2, "old2"), (3, "deleted3"),
                     (5, "old5"), (6, "before_delete6"), (8, "at_frontier8")]
    events = [
        (1, "0/20", "D", 2, "old2"), (2, "0/20", "I", 2, "new2"),
        (3, "0/20", "D", 3, "deleted3"), (4, "0/20", "I", 4, "insert4"),
        (5, "0/20", "D", 5, "old5"), (6, "0/20", "I", 5, "middle5"),
        (7, "0/20", "D", 5, "middle5"), (8, "0/20", "I", 5, "latest5"),
        (9, "0/20", "D", 6, "before_delete6"),
        (10, "0/20", "I", 6, "reinsert6"),
        (11, "0/10", "D", 8, "before_frontier8"),
        (12, "0/10", "I", 8, "at_frontier8"),
    ]
    buffer = f'pgtrickle_changes."changes_{stable_name}"'
    event_values = ",\n".join(
        f"({change_id}, '{lsn}'::pg_lsn, '{action}', "
        f"{values(satz_id, tag)[1:-1]})"
        for change_id, lsn, action, satz_id, tag in events
    )
    cte = frontier_source_cte("a", "pg_temp", "ffavail_frontier_source", stable_name, "0/10")
    sql = f"""BEGIN;
CREATE TEMP TABLE pg_temp.ffavail_frontier_source ({definitions});
CREATE TEMP TABLE pg_temp.ffavail_frontier_expected (LIKE pg_temp.ffavail_frontier_source INCLUDING ALL);
CREATE TABLE {buffer} (change_id bigint, lsn pg_lsn, action char(1), {definitions});
INSERT INTO pg_temp.ffavail_frontier_source ({quoted_names}) VALUES
  {", ".join(values(satz_id, tag) for satz_id, tag in current_rows)};
INSERT INTO pg_temp.ffavail_frontier_expected ({quoted_names}) VALUES
  {", ".join(values(satz_id, tag) for satz_id, tag in expected_rows)};
INSERT INTO {buffer} (change_id, lsn, action, {quoted_names}) VALUES
  {event_values};
WITH {cte}, differences AS (
  (SELECT * FROM frontier_source_a EXCEPT ALL
   SELECT * FROM pg_temp.ffavail_frontier_expected)
  UNION ALL
  (SELECT * FROM pg_temp.ffavail_frontier_expected EXCEPT ALL
   SELECT * FROM frontier_source_a)
)
SELECT count(*) FROM differences;
ROLLBACK;"""
    result = psql_command(host, port, sql)
    if result != "0":
        raise RunError(f"frontier source reconstruction self-check found {result} differing rows")
    return {
        "passed": True,
        "frontier": "0/10",
        "cases": ["unchanged", "insert", "update", "delete", "repeated update",
                  "delete then reinsert", "change exactly at frontier"],
        "compared_columns": len(names),
        "comparison": "EXCEPT ALL in both directions over all 61 source columns",
    }


def create_oracle_and_compare(host: str, port: int, run: int, workdir: Path, checkpoint: str) -> dict[str, Any]:
    src, silver, gold, oracle = f"ffsrc_{run}", f"silver_{run}", f"gold_{run}", f"oracle_{run}"
    cleanup_oracle(host, port, run)
    psql_command(host, port, f"CREATE SCHEMA {oracle};")
    silver_query, frontier_metadata, snapshot_sql = frontier_oracle_query(host, port, run)
    (workdir / f"frontier-{checkpoint}.json").write_text(
        json.dumps(frontier_metadata, indent=2) + "\n", encoding="utf-8")
    (workdir / f"oracle-source-snapshot-{checkpoint}.sql").write_text(snapshot_sql + "\n", encoding="utf-8")
    psql_command(host, port, snapshot_sql, timeout=7200)
    gold_query = make_gold_query(oracle, "umsatzstatistik")
    psql_command(host, port, f"""SELECT pgtrickle.create_stream_table(name => '{oracle}.umsatzstatistik', query => $$ {silver_query} $$,
  schedule => '7d', refresh_mode => 'FULL');
SELECT pgtrickle.create_stream_table(name => '{oracle}.umsatz_kunde_monat', query => $$ {gold_query} $$,
  schedule => '7d', refresh_mode => 'DIFFERENTIAL');""", timeout=7200)
    deadline = time.monotonic() + 7200
    while time.monotonic() < deadline:
        counts = psql_command(host, port, f"SELECT count(*) FILTER (WHERE is_populated)::text || '/' || count(*)::text FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{oracle}'")
        if counts == "2/2":
            break
        time.sleep(1)
    else:
        raise RunError("FULL reference stream tables did not populate")
    # Let gold consume the cutover's deferred signed diff before comparison.
    psql_command(host, port, f"SELECT pgtrickle.refresh_stream_table('{gold}.umsatz_kunde_monat')", timeout=7200)
    checks = {
        "frontier": frontier_metadata["frontier"],
        "source_snapshot_method": "materialized independent source tables from current rows unchanged after the exact committed frontier plus the first post-frontier CDC image per primary key when its action is delete",
        "comparison_method": "full outer join on row identities after proving actual __pgt_row_id values unique; IS DISTINCT FROM compares every requested user and aggregate-state column exactly",
    }
    silver_columns = [name for name, _ in columns()] + ["__pgt_row_id"]
    gold_columns = ["fa_nr_src", "jahrmonat", "satz_art", "kto_nr", "menge", "wert", "saetze", "__pgt_row_id"]
    for label, left_schema, left_table, right_schema, expected in [
        ("silver", silver, "umsatzstatistik", oracle, silver_columns),
        ("gold", gold, "umsatz_kunde_monat", oracle, gold_columns),
    ]:
        left = f"{left_schema}.{left_table}"
        right_table = "umsatzstatistik" if label == "silver" else "umsatz_kunde_monat"
        right = f"{right_schema}.{right_table}"
        for relation in (left, right):
            duplicate_ids = psql_command(host, port, f'''SELECT EXISTS (
              SELECT 1 FROM {relation} GROUP BY "__pgt_row_id" HAVING count(*) > 1 LIMIT 1)''', timeout=7200)
            if duplicate_ids != "f":
                raise RunError(f"exact oracle requires unique __pgt_row_id values in {relation}; duplicates found: {duplicate_ids}")
        actual = relation_columns(host, port, left_schema, left_table)
        reference = relation_columns(host, port, right_schema, right_table)
        missing = sorted(set(expected) - set(actual) | (set(expected) - set(reference)))
        if missing:
            raise RunError(f"{label} oracle is missing required output/identity columns: {missing}")
        actual_internal = {name for name in actual if name.startswith("__pgt_") and name not in expected}
        reference_internal = {name for name in reference if name.startswith("__pgt_") and name not in expected}
        internal_columns_match = actual_internal == reference_internal
        compared = expected + sorted(actual_internal & reference_internal)
        def difference_count(columns_to_compare: list[str], *, normalize_special: bool = True) -> int:
            return int(psql_command(host, port, exact_diff_count_sql(
                left, right, columns_to_compare, normalize_special=normalize_special), timeout=7200))

        user_columns = [name for name in expected if name != "__pgt_row_id"]
        # A full-row exact match already proves each component, avoiding repeated full scans.
        all_differences = difference_count(compared)
        diagnostics_run = all_differences != 0
        if diagnostics_run:
            user_differences = difference_count(user_columns)
            identity_differences = difference_count(["__pgt_row_id"])
            output_differences = difference_count(expected)
            internal_differences = {
                name: difference_count(user_columns + [name])
                for name in sorted(actual_internal & reference_internal)
            }
            raw_internal_differences = {
                name: difference_count(user_columns + [name], normalize_special=False)
                for name in sorted(actual_internal & reference_internal)
                if name.startswith("__pgt_aux_special_")
            }
        else:
            user_differences = identity_differences = output_differences = 0
            internal_differences = {name: 0 for name in sorted(actual_internal & reference_internal)}
            raw_internal_differences = {}
        internal_samples = {}
        for name, count in internal_differences.items():
            if count:
                field = f'"{name}"'
                sample_sql = f"""SELECT coalesce(json_agg(row_to_json(sample))::text, '[]') FROM (
                  SELECT actual.__pgt_row_id::text AS row_id,
                         actual.fa_nr_src, actual.jahrmonat, actual.satz_art, actual.kto_nr,
                         actual.{field}::text AS actual_state, reference.{field}::text AS reference_state,
                         (actual.{field}->>'finite')::numeric AS actual_finite,
                         (reference.{field}->>'finite')::numeric AS reference_finite
                    FROM {left} actual JOIN {right} reference USING (__pgt_row_id)
                   WHERE actual.{field} IS DISTINCT FROM reference.{field}
                   ORDER BY actual.__pgt_row_id LIMIT 5
                ) sample"""
                internal_samples[name] = json.loads(psql_command(host, port, sample_sql, timeout=7200))
        checks[label] = {"different_rows": all_differences,
                         "user_column_different_rows": user_differences,
                         "row_identity_different_rows": identity_differences,
                         "output_and_identity_different_rows": output_differences,
                         "internal_state_different_rows_by_column": internal_differences,
                         "raw_internal_state_different_rows_by_column": raw_internal_differences,
                         "component_diagnostics_run": diagnostics_run,
                         "internal_state_samples_by_column": internal_samples,
                         "internal_state_normalization": "special-state finite subtotal strings cast to numeric; nan/pos/neg counts remain exact",
                         "columns_compared": compared,
                         "live_only_internal_columns": sorted(actual_internal - reference_internal),
                         "reference_only_internal_columns": sorted(reference_internal - actual_internal),
                         "passed": False}
        checks[label]["passed"] = all_differences == 0 and internal_columns_match
    checks["passed"] = checks["silver"]["passed"] and checks["gold"]["passed"]
    (workdir / f"oracle-{checkpoint}.json").write_text(json.dumps(checks, indent=2) + "\n", encoding="utf-8")
    psql_command(host, port, f"SELECT pgtrickle.drop_stream_table('{oracle}.umsatz_kunde_monat'); SELECT pgtrickle.drop_stream_table('{oracle}.umsatzstatistik'); DROP SCHEMA {oracle} CASCADE;", timeout=7200)
    return checks


def relation_columns(host: str, port: int, schema: str, table: str) -> list[str]:
    result = psql_command(host, port, f"""SELECT coalesce(json_agg(a.attname::text ORDER BY a.attnum),'[]'::json)::text
      FROM pg_attribute a
      JOIN pgtrickle.pgt_stream_tables s ON s.pgt_relid = a.attrelid
     WHERE s.pgt_schema='{schema}' AND s.pgt_name='{table}'
       AND a.attnum > 0 AND NOT a.attisdropped""")
    return json.loads(result)


def cleanup_oracle(host: str, port: int, run: int) -> None:
    oracle = f"oracle_{run}"
    for table in ("umsatz_kunde_monat", "umsatzstatistik"):
        exists = psql_command(host, port, f"SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{oracle}' AND pgt_name='{table}')")
        if exists == "t":
            psql_command(host, port, f"SELECT pgtrickle.drop_stream_table('{oracle}.{table}')", timeout=7200)
    psql_command(host, port, f"DROP SCHEMA IF EXISTS {oracle} CASCADE", timeout=7200)


def non_differential_refreshes(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {"pgt_name": row.get("pgt_name"), "action": row.get("action"), "status": row.get("status")}
        for row in entries if row.get("action") not in {"DIFFERENTIAL", "NO_DATA"}
    ]


def bounded_source_stage_counts(entries: list[dict[str, Any]], table_name: str) -> list[int | None]:
    counts: list[int | None] = []
    for row in entries:
        if row.get("pgt_name") != table_name or row.get("action") != "DIFFERENTIAL" or row.get("status") != "COMPLETED":
            continue
        try:
            detail = json.loads(row.get("refresh_reason_detail") or "{}")
            count = detail.get("bounded_sources_staged")
            counts.append(int(count) if count is not None else None)
        except (AttributeError, TypeError, ValueError, json.JSONDecodeError):
            counts.append(None)
    return counts


def run_differential_cycles(host: str, port: int, run: int, mode: str, paths: dict[str, Path],
                            workdir: Path, seed: int, timeout: int) -> dict[str, Any]:
    silver, gold, src = f"silver_{run}", f"gold_{run}", f"ffsrc_{run}"
    psql_command(host, port, f"SELECT pgtrickle.alter_stream_table('{silver}.umsatzstatistik', schedule => '1s')", timeout=7200)
    psql_command(host, port, f"SELECT pgtrickle.alter_stream_table('{gold}.umsatz_kunde_monat', schedule => '1s')")
    before = psql_command(host, port, """SELECT coalesce(sum(calls),0) FROM pg_stat_statements
      WHERE query ILIKE 'CREATE TEMP TABLE pg_temp.%__pgt_bound_%'""")
    before_calls = int(before)
    start_at = psql_command(host, port, "SELECT clock_timestamp()::text")
    env = workload_env()
    cycle_log = (workdir / "pgbench" / "cycle-writer.stdout.log").open("wb")
    proc = subprocess.Popen(
        pgbench_args(host, port, paths["cycle_writer.sql"], workdir / "pgbench" / "cycle-writer",
                     clients=1, duration=timeout, rate=0.5, seed=seed + 700,
                     variables={"run_id": str(run), "batch_min": "1000", "batch_max": "1000", "a_rows": "1000000", "rows": "1000000"}),
        stdout=cycle_log, stderr=subprocess.STDOUT, env=env)
    started = time.monotonic()
    counts = {"silver": 0, "gold": 0}
    cycle_history: list[dict[str, Any]] = []

    def read_cycle_history() -> list[dict[str, Any]]:
        raw = psql_command(host, port, f"""SELECT coalesce(json_agg(json_build_object('pgt_name',s.pgt_name,'action',h.action,'status',h.status,'start_time',h.start_time,'duration_ms',h.duration_ms,'refresh_reason_detail',h.refresh_reason_detail)
          ORDER BY h.start_time)::text, '[]')
          FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
         WHERE s.pgt_schema IN ('{silver}','{gold}') AND h.start_time >= '{start_at}'""")
        return json.loads(raw)

    def cycle_counts(entries: list[dict[str, Any]]) -> dict[str, int]:
        return {
            key: sum(1 for row in entries
                     if row["pgt_name"] == table and row["action"] == "DIFFERENTIAL"
                     and row["status"] == "COMPLETED")
            for key, table in (("silver", "umsatzstatistik"), ("gold", "umsatz_kunde_monat"))
        }

    try:
        while time.monotonic() - started < timeout:
            cycle_history = read_cycle_history()
            counts = cycle_counts(cycle_history)
            if counts["silver"] >= 5 and counts["gold"] >= 5:
                break
            time.sleep(0.5)
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.terminate()
                proc.wait(timeout=10)
        cycle_log.close()
    # Keep the exact-frontier oracle from racing another scheduled refresh.
    psql_command(host, port, f"SELECT pgtrickle.alter_stream_table('{silver}.umsatzstatistik', schedule => '7d')")
    psql_command(host, port, f"SELECT pgtrickle.alter_stream_table('{gold}.umsatz_kunde_monat', schedule => '7d')")
    # Drain any batch that committed as pgbench handled SIGINT; these are extra
    # differential cycles and keep the final oracle at the latest source state.
    psql_command(host, port, f"SELECT pgtrickle.refresh_stream_table('{silver}.umsatzstatistik')", timeout=7200)
    psql_command(host, port, f"SELECT pgtrickle.refresh_stream_table('{gold}.umsatz_kunde_monat')", timeout=7200)
    cycle_history = read_cycle_history()
    counts = cycle_counts(cycle_history)
    non_differential = non_differential_refreshes(cycle_history)
    bounded_stage_counts = bounded_source_stage_counts(cycle_history, "umsatz_kunde_monat")
    bounded_stage_verified = len(bounded_stage_counts) >= 5 and all(count == 0 for count in bounded_stage_counts)
    after = psql_command(host, port, """SELECT coalesce(sum(calls),0) FROM pg_stat_statements
      WHERE query ILIKE 'CREATE TEMP TABLE pg_temp.%__pgt_bound_%'""")
    after_calls = int(after)
    copy_delta = max(0, after_calls - before_calls)
    result = {"differential_cycles": counts, "cycle_history": cycle_history,
              "bounded_temp_copy_calls_before": before_calls,
              "bounded_temp_copy_calls_after": after_calls,
              "bounded_temp_copy_call_delta": copy_delta,
              "gold_bounded_sources_staged_by_cycle": bounded_stage_counts,
              "issue_1552_lazy_bounded_source_check_passed": bounded_stage_verified,
              "non_differential_refreshes": non_differential,
              "passed": counts["silver"] >= 5 and counts["gold"] >= 5
                        and copy_delta == 0 and bounded_stage_verified and not non_differential}
    (workdir / "differential-cycles.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def export_run_tables(host: str, port: int, run: int, out: Path) -> None:
    for table, file in [("lock_samples", "lock-samples.tsv"), ("resource_samples", "resource-samples.tsv")]:
        sql = f"COPY (SELECT * FROM ffavail.{table} WHERE run_id={run} ORDER BY sampled_at) TO STDOUT WITH (FORMAT csv, HEADER true, DELIMITER E'\\t')"
        env = os.environ.copy()
        env.update({"PGPASSWORD": database_password(), "PGAPPNAME": "ffavail-export"})
        result = subprocess.run(["psql", "-h", host, "-p", str(port), "-U", "postgres", "-d", "postgres", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql],
                               env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=7200)
        if result.returncode:
            raise RunError(f"failed to export {table}: {result.stdout[-2000:]}")
        (out / file).write_text(result.stdout, encoding="utf-8")
    history = psql_command(host, port, f"""SELECT coalesce(json_agg(json_build_object('pgt_schema',s.pgt_schema,'pgt_name',s.pgt_name,'history',row_to_json(h)) ORDER BY h.start_time)::text, '[]')
      FROM pgtrickle.pgt_refresh_history h JOIN pgtrickle.pgt_stream_tables s USING (pgt_id)
     WHERE s.pgt_schema IN ('silver_{run}','gold_{run}','other_{run}')""")
    (out / "refresh-history.json").write_text(json.dumps(json.loads(history), indent=2) + "\n", encoding="utf-8")
    builds = psql_command(host, port, f"""SELECT coalesce(json_agg(row_to_json(b) ORDER BY build_id)::text, '[]')
      FROM pgtrickle.pgt_shadow_builds b WHERE pgt_schema='silver_{run}' AND pgt_name='umsatzstatistik'""")
    (out / "shadow-builds.json").write_text(json.dumps(json.loads(builds), indent=2) + "\n", encoding="utf-8")
    config = psql_command(host, port, """SELECT json_object_agg(name, json_build_object('setting',setting,'unit',unit,'source',source))::text FROM pg_settings""")
    (out / "pg-settings.json").write_text(
        json.dumps(redact_pg_settings(json.loads(config)), indent=2) + "\n", encoding="utf-8"
    )
    wal = psql_command(host, port, "SELECT wal_bytes::text FROM pg_stat_wal")
    (out / "wal-final.json").write_text(json.dumps({"wal_bytes": int(wal)}, indent=2) + "\n", encoding="utf-8")
    vacuum = psql_command(host, port, f"""SELECT coalesce(json_agg(row_to_json(v) ORDER BY schemaname,relname)::text, '[]')
      FROM pg_stat_user_tables v
     WHERE schemaname IN ('ffsrc_{run}','silver_{run}','gold_{run}','other_{run}')""")
    (out / "vacuum-stats.json").write_text(json.dumps(json.loads(vacuum), indent=2) + "\n", encoding="utf-8")


def cleanup_run(host: str, port: int, run: int) -> None:
    for schema, table in [
        (f"oracle_{run}", "umsatz_kunde_monat"),
        (f"oracle_{run}", "umsatzstatistik"),
        (f"gold_{run}", "umsatz_kunde_monat"),
        (f"other_{run}", "other_st"),
        (f"silver_{run}", "umsatzstatistik"),
    ]:
        exists = psql_command(host, port, f"SELECT EXISTS (SELECT 1 FROM pgtrickle.pgt_stream_tables WHERE pgt_schema='{schema}' AND pgt_name='{table}')")
        if exists == "t":
            psql_command(host, port, f"SELECT pgtrickle.drop_stream_table('{schema}.{table}')", timeout=7200)
    for schema in (f"oracle_{run}", f"gold_{run}", f"other_{run}", f"silver_{run}", f"ffsrc_{run}"):
        psql_command(host, port, f"DROP SCHEMA IF EXISTS {schema} CASCADE", timeout=7200)


def pgbench_samples(out: Path, name: str) -> list[tuple[int, float]]:
    samples: list[tuple[int, float]] = []
    for path in (out / "pgbench").glob(f"{name}.*"):
        if not path.is_file() or path.suffix == ".log":
            continue
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for line in lines:
            sample = parse_pgbench_log_line(line)
            if sample is not None:
                samples.append(sample)
    return samples


def pgbench_sql_errors(out: Path) -> list[dict[str, str]]:
    errors: list[dict[str, str]] = []
    for path in sorted((out / "pgbench").glob("*.stdout.log")):
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for line in lines:
            if re.search(r"\b(?:ERROR|FATAL|PANIC):", line, re.IGNORECASE):
                errors.append({"log": path.name, "message": line.strip()})
    return errors


def parse_pgbench_log_line(line: str) -> tuple[int, float] | None:
    parts = line.split()
    if len(parts) < 6:
        return None
    try:
        latency_us = int(parts[2])
        completion_us = int(parts[4]) * 1_000_000 + int(parts[5])
    except ValueError:
        return None
    return completion_us - latency_us, latency_us / 1000.0


def server_writer_samples(log_slice: bytes, name: str) -> list[tuple[int, float]]:
    app = "ffavail-writer" if name == "writer" else "ffavail-other-writer"
    source_table = name == "writer"
    pattern = re.compile(
        r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+) UTC \[(\d+)\] "
        r"app=([^ ]*) .*?LOG: +duration: +([\d.]+) ms +statement: +(.*)$",
        re.IGNORECASE)
    samples: list[tuple[int, float]] = []
    pending: dict[str, dict[str, float | int]] = {}

    def finish(pid: str) -> None:
        transaction = pending.pop(pid, None)
        if transaction and transaction["duration_ms"] > 0:
            duration_ms = float(transaction["duration_ms"])
            samples.append((int(transaction["timestamp_us"] - duration_ms * 1000), duration_ms))

    for line in log_slice.decode("utf-8", errors="replace").splitlines():
        match = pattern.match(line)
        if not match or match.group(3) != app:
            continue
        pid, statement = match.group(2), match.group(5).lstrip().lower()
        try:
            stamp = dt.datetime.fromisoformat(match.group(1)).replace(tzinfo=dt.timezone.utc)
            timestamp_us = int(stamp.timestamp() * 1_000_000)
            duration_ms = float(match.group(4))
        except (ValueError, OverflowError):
            continue
        if source_table:
            insert = re.match(r'insert\s+into\s+"?ffsrc_\d+"?\."?erp_sales_a"?\b', statement)
            dml = re.match(r'(?:update|delete\s+from)\s+"?ffsrc_\d+"?\."?erp_sales_a"?\b', statement)
        else:
            insert = re.match(r'insert\s+into\s+"?other_\d+"?\."?source"?\b', statement)
            dml = False
        if insert:
            finish(pid)
            pending[pid] = {"timestamp_us": timestamp_us, "duration_ms": duration_ms}
        elif dml and pid in pending:
            pending[pid]["timestamp_us"] = timestamp_us
            pending[pid]["duration_ms"] = float(pending[pid]["duration_ms"]) + duration_ms
        elif statement.startswith(("commit", "end")):
            if pid in pending:
                pending[pid]["timestamp_us"] = timestamp_us
                pending[pid]["duration_ms"] = float(pending[pid]["duration_ms"]) + duration_ms
                finish(pid)
    for pid in list(pending):
        finish(pid)
    return samples


def pgbench_latencies(out: Path, refresh: dict[str, Any],
                      log_slice: bytes = b"") -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    stats: dict[str, dict[str, Any]] = {}
    disruption: dict[str, Any] = {}
    start_us = refresh.get("started_epoch_us")
    end_us = refresh.get("finished_epoch_us")
    for name in ("writer", "reader_silver", "reader_gold", "other_writer"):
        samples = pgbench_samples(out, name)
        method = "pgbench per-transaction log"
        if not samples and name in {"writer", "other_writer"}:
            samples = server_writer_samples(log_slice, name)
            method = "PostgreSQL per-statement DML durations; transaction totals sum DML and logged commit"
        values = [latency for _, latency in samples]
        stats[name] = distribution(values)
        stats[name]["measurement_method"] = method
        if start_us is None or end_us is None:
            disruption[name] = {"baseline_p50_ms": None, "transactions_during_refresh": 0, "excess_latency_ms": None}
            continue
        baseline = [latency for timestamp, latency in samples
                    if start_us - 5_000_000 <= timestamp and timestamp + latency * 1000 < start_us]
        during = [latency for timestamp, latency in samples
                  if timestamp <= end_us and timestamp + latency * 1000 >= start_us]
        baseline_p50 = percentile(baseline, 0.5)
        disruption[name] = {
            "baseline_p50_ms": baseline_p50,
            "transactions_during_refresh": len(during),
            "excess_latency_ms": (sum(max(0.0, value - baseline_p50) for value in during) if baseline_p50 is not None else None),
        }
    return stats, disruption


def lock_wait_stats(path: Path) -> dict[str, Any]:
    def empty_diagnostics() -> dict[str, Any]:
        return {
            "lock_kind": {
                name: {"sample_rows": 0, "waiter_pids": [], "blockers": [], "phases": []}
                for name in ("relation_extension", "relation_level", "snapshot_fencing_candidate", "other_source_wait")
            },
            "causality": {
                name: {"sample_rows": 0, "waiter_pids": [], "blockers": [], "phases": []}
                for name in ("writer_to_writer", "refresh_strategy_attributable",
                             "shadow_induced_candidate", "unattributed_writer_wait")
            },
        }

    if not path.exists():
        return {
            "method": "sampled pg_locks intervals; raw rows in lock-samples.tsv",
            "sampler_samples": 0,
            "source_writer_wait_ms": distribution([]),
            "source_writer_wait_by_causality": {},
            "shadow_worker_pid_samples": [],
            "silver_reader_wait_ms": distribution([]),
            "gold_reader_wait_ms": distribution([]),
            "diagnostic_classification": empty_diagnostics(),
        }
    import csv
    rows = list(csv.DictReader(path.open(encoding="utf-8"), delimiter="\t"))
    sample_times: set[dt.datetime] = set()
    events: dict[tuple[str, str, str, str], list[dt.datetime]] = {}
    holds: dict[tuple[str, str, str], list[dt.datetime]] = {}
    causal_events: dict[tuple[str, str, str, str, str], list[dt.datetime]] = {}
    shadow_worker_pid_samples: list[dict[str, Any]] = []
    diagnostic_classification = empty_diagnostics()

    def record(bucket: dict[str, Any], row: dict[str, str], blockers: list[Any]) -> None:
        bucket["sample_rows"] += 1
        pid = row.get("pid")
        if pid and pid not in bucket["waiter_pids"]:
            bucket["waiter_pids"].append(pid)
        phase = row.get("shadow_phase") or "unknown"
        if phase not in bucket["phases"]:
            bucket["phases"].append(phase)
        for blocker in blockers:
            if blocker not in bucket["blockers"]:
                bucket["blockers"].append(blocker)

    for row in rows:
        try:
            stamp = dt.datetime.fromisoformat(row["sampled_at"])
        except (ValueError, KeyError):
            continue
        sample_times.add(stamp)
        app, relation, mode, granted = row.get("application_name", ""), row.get("relation_name", ""), row.get("mode", ""), row.get("granted", "")
        if granted == "f" and row.get("wait_event_type") == "Lock":
            if app == "ffavail-writer":
                try:
                    blockers = json.loads(row.get("blocker_processes") or "[]")
                except json.JSONDecodeError:
                    blockers = []
                if not isinstance(blockers, list):
                    blockers = []
                locktype = row.get("locktype", "")
                phase = row.get("shadow_phase", "")
                if locktype == "extend":
                    lock_kind = "relation_extension"
                elif locktype == "relation":
                    lock_kind = "relation_level"
                elif phase == "SNAPSHOT_FENCING" and locktype in {"transactionid", "virtualxid"}:
                    lock_kind = "snapshot_fencing_candidate"
                else:
                    lock_kind = "other_source_wait"
                record(diagnostic_classification["lock_kind"][lock_kind], row, blockers)
                blocker_apps = {
                    str(item.get("application_name", ""))
                    for item in blockers if isinstance(item, dict)
                }
                blocker_types = {
                    str(item.get("backend_type", "")).lower()
                    for item in blockers if isinstance(item, dict)
                }
                shadow_blockers = [item for item in blockers if isinstance(item, dict)
                                   and item.get("shadow_build_id") is not None]
                if shadow_blockers:
                    for blocker in shadow_blockers:
                        shadow_worker_pid_samples.append({
                            "sampled_at": stamp.isoformat(),
                            "pid": str(blocker.get("pid", "")),
                            "build_id": blocker.get("shadow_build_id"),
                            "phase": blocker.get("shadow_phase") or phase or "unknown",
                        })
                if blockers and len(shadow_blockers) == len(blockers):
                    causality = "refresh_strategy_attributable"
                elif (blockers and not shadow_blockers
                      and all(item.get("application_name") == "ffavail-writer"
                              for item in blockers if isinstance(item, dict))
                      and all(isinstance(item, dict) for item in blockers)):
                    causality = "writer_to_writer"
                elif phase and any("background worker" in kind for kind in blocker_types):
                    causality = "shadow_induced_candidate"
                else:
                    causality = "unattributed_writer_wait"
                record(diagnostic_classification["causality"][causality], row, blockers)
                if app == "ffavail-writer":
                    phase_key = phase or "unknown"
                    key = (causality, phase_key, row.get("pid", ""), relation, mode)
                    causal_events.setdefault(key, []).append(stamp)
            if app == "ffavail-writer" and mode == "RowExclusiveLock":
                key = ("source_writer", row.get("pid", ""), relation, mode)
                events.setdefault(key, []).append(stamp)
            elif app == "ffavail-reader-silver" and mode == "AccessShareLock":
                key = ("silver_reader", row.get("pid", ""), relation, mode)
                events.setdefault(key, []).append(stamp)
            elif app == "ffavail-reader-gold" and mode == "AccessShareLock":
                key = ("gold_reader", row.get("pid", ""), relation, mode)
                events.setdefault(key, []).append(stamp)
        if granted == "t" and mode in {"ShareLock", "AccessExclusiveLock"}:
            key = (row.get("pid", ""), relation, mode)
            holds.setdefault(key, []).append(stamp)
    intervals_ms = sorted((right - left).total_seconds() * 1000
                          for left, right in zip(sorted(sample_times), sorted(sample_times)[1:])
                          if right > left)
    period_ms = percentile(intervals_ms, 0.5) or 100.0
    waits: dict[str, list[float]] = {"source_writer": [], "silver_reader": [], "gold_reader": []}

    def sampled_intervals(samples: list[dt.datetime]) -> list[float]:
        intervals: list[float] = []
        if not samples:
            return intervals
        samples.sort()
        first = previous = samples[0]
        for stamp in samples[1:]:
            if (stamp - previous).total_seconds() * 1000 > period_ms * 1.5:
                intervals.append(max(period_ms, (previous - first).total_seconds() * 1000 + period_ms))
                first = stamp
            previous = stamp
        intervals.append(max(period_ms, (previous - first).total_seconds() * 1000 + period_ms))
        return intervals

    for key, stamps in events.items():
        waits[key[0]].extend(sampled_intervals(stamps))
    source_writer_wait_by_causality: dict[str, Any] = {}
    causal_durations: dict[str, dict[str, list[float]]] = {}
    for (causality, phase, _pid, _relation, _mode), stamps in causal_events.items():
        causal_durations.setdefault(causality, {}).setdefault(phase, []).extend(sampled_intervals(stamps))
    for causality, phases in causal_durations.items():
        source_writer_wait_by_causality[causality] = {
            "phases": {phase: distribution(durations) for phase, durations in sorted(phases.items())},
            "samples": sum(item["samples"] for item in
                           (distribution(durations) for durations in phases.values())),
        }
    hold_durations = {"source_share": [], "target_access_exclusive": []}
    for (_, relation, mode), stamps in holds.items():
        durations = sampled_intervals(stamps)
        if mode == "ShareLock" and ".erp_sales_" in relation:
            hold_durations["source_share"].extend(durations)
        elif mode == "AccessExclusiveLock" and ".umsatzstatistik" in relation:
            hold_durations["target_access_exclusive"].extend(durations)
    return {
        "method": "sampled pg_locks intervals; resolution uses the median observed sample interval (ms)",
        "sampler_samples": len(sample_times),
        "observed_sample_interval_ms": period_ms,
        "source_writer_wait_ms": distribution(waits["source_writer"]),
        "source_writer_wait_by_causality": source_writer_wait_by_causality,
        "shadow_worker_pid_samples": shadow_worker_pid_samples,
        "silver_reader_wait_ms": distribution(waits["silver_reader"]),
        "gold_reader_wait_ms": distribution(waits["gold_reader"]),
        "source_share_lock_hold_ms": distribution(hold_durations["source_share"]),
        "silver_access_exclusive_lock_hold_ms": distribution(hold_durations["target_access_exclusive"]),
        "diagnostic_classification": diagnostic_classification,
    }


def resource_stats(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    import csv
    rows = list(csv.DictReader(path.open(encoding="utf-8"), delimiter="\t"))
    numeric = {key: [] for key in (
        "database_bytes", "wal_bytes", "wal_files_bytes", "pinned_buffer_bytes",
        "pinned_buffer_rows", "pin_relation_bytes", "temp_files", "temp_bytes", "temp_dir_bytes",
    )}
    silver_lag: list[float] = []
    gold_age: list[float] = []
    for row in rows:
        for key in numeric:
            try:
                numeric[key].append(float(row[key]))
            except (ValueError, KeyError):
                pass
        try:
            source = dt.datetime.fromisoformat(row["source_max_at"])
            silver = dt.datetime.fromisoformat(row["silver_max_at"])
            silver_lag.append(max(0.0, (source - silver).total_seconds() * 1000))
        except (ValueError, KeyError, TypeError):
            pass
        try:
            refreshed = dt.datetime.fromisoformat(row["gold_last_refresh"])
            sampled = dt.datetime.fromisoformat(row["sampled_at"])
            gold_age.append(max(0.0, (sampled - refreshed).total_seconds() * 1000))
        except (ValueError, KeyError, TypeError):
            pass
    peaks = {key: max(values) if values else None for key, values in numeric.items()}
    pin_bytes = numeric["pinned_buffer_bytes"]
    pin_rows = numeric["pinned_buffer_rows"]
    wal_values = numeric["wal_bytes"]
    peak_disk_values = [int(float(row["database_bytes"]) + float(row["wal_files_bytes"]))
                        for row in rows if row.get("database_bytes") and row.get("wal_files_bytes")]
    other_counts = [int(float(row["other_refresh_count"])) for row in rows if row.get("other_refresh_count")]
    other_refreshes = [row["other_last_refresh"] for row in rows if row.get("other_last_refresh")]
    return {"samples": len(rows), "peaks": peaks,
            "freshness_method": "latest ffavail-writer state_change/query_start from pg_stat_activity versus silver pgt_stream_tables.data_timestamp",
            "retention_pin_method": "pg_stat_all_tables.n_live_tup row estimate plus heap and total relation sizes; no CDC heap scan",
            "retention_pin_growth": {
                "buffer_bytes_over_first_sample": max(pin_bytes) - pin_bytes[0] if pin_bytes else None,
                "buffer_rows_over_first_sample": max(pin_rows) - pin_rows[0] if pin_rows else None,
            },
            "wal_generated_bytes": max(wal_values) - min(wal_values) if wal_values else None,
            "temp_bytes_generated": (max(numeric["temp_bytes"]) - min(numeric["temp_bytes"])) if numeric["temp_bytes"] else None,
            "temp_files_generated": (max(numeric["temp_files"]) - min(numeric["temp_files"])) if numeric["temp_files"] else None,
            "peak_database_plus_wal_bytes": max(peak_disk_values) if peak_disk_values else None,
            "silver_staleness_ms": distribution(silver_lag), "gold_refresh_age_ms": distribution(gold_age),
            "unrelated_stream_progress": {
                "completed_refreshes_during_sampling": max(other_counts) - min(other_counts) if other_counts else 0,
                "last_refresh_observed_at": other_refreshes[-1] if other_refreshes else None,
            }}


def lock_wait_log_stats(
    log_slice: bytes,
    build_status_path: Path | None = None,
    shadow_worker_pid_samples: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    apps = {
        "ffavail-writer": "source_writer",
        "ffavail-reader-silver": "silver_reader",
        "ffavail-reader-gold": "gold_reader",
    }
    pattern = re.compile(
        r"\[(\d+)\].*?\bapp=(ffavail-writer|ffavail-reader-silver|ffavail-reader-gold)\b.*?"
        r"\bLOG:\s+process\s+(\d+)\s+"
        r"(still waiting|acquired)\s+(?:for\s+)?(\w+)"
        r"(?:\s+on\s+(.*?))?\s+after\s+([\d.]+)\s+ms\b",
        re.IGNORECASE,
    )
    detail_pattern = re.compile(
        r"\[(\d+)\].*?\bapp=(ffavail-writer|ffavail-reader-silver|ffavail-reader-gold)\b.*?"
        r"\bDETAIL:\s+Process holding the lock:\s+([\d, ]+)",
        re.IGNORECASE,
    )
    identity_pattern = re.compile(r"\[(\d+)\].*?\bapp=([^ ]+)")
    pid_app = {
        match.group(1): match.group(2).lower()
        for line in log_slice.decode("utf-8", errors="replace").splitlines()
        if (match := identity_pattern.search(line))
    }
    phase_samples: list[tuple[int, str]] = []
    if build_status_path and build_status_path.exists():
        try:
            for raw in build_status_path.read_text(encoding="utf-8").splitlines():
                sample = json.loads(raw)
                sampled_at = dt.datetime.fromisoformat(sample["sampled_at"])
                if sampled_at.tzinfo is None:
                    sampled_at = sampled_at.replace(tzinfo=dt.timezone.utc)
                phase_samples.append((int(sampled_at.timestamp() * 1_000_000), str(sample["state"])))
        except (OSError, TypeError, ValueError, KeyError, json.JSONDecodeError):
            phase_samples = []
    phase_samples.sort()
    worker_samples: list[tuple[int, str, str, Any]] = []
    for sample in shadow_worker_pid_samples or []:
        try:
            sampled_at = dt.datetime.fromisoformat(str(sample["sampled_at"]))
            if sampled_at.tzinfo is None:
                sampled_at = sampled_at.replace(tzinfo=dt.timezone.utc)
            worker_samples.append((int(sampled_at.timestamp() * 1_000_000),
                                   str(sample["pid"]), str(sample["phase"]), sample.get("build_id")))
        except (TypeError, ValueError, KeyError):
            continue
    waits: dict[str, list[float]] = {name: [] for name in apps.values()}
    events: list[dict[str, Any]] = []
    pending: dict[tuple[str, str], list[int]] = {}
    pending_waits: dict[tuple[str, str, str, str], list[int]] = {}
    for line in log_slice.decode("utf-8", errors="replace").splitlines():
        match = pattern.search(line)
        if match:
            log_pid, app, waiter_pid, status, mode, target, duration = match.groups()
            waits[apps[app.lower()]].append(float(duration))
            target = target or "unknown"
            lower_target = target.lower()
            if lower_target.startswith("extension of relation"):
                lock_kind = "relation_extension"
            elif lower_target.startswith("relation "):
                lock_kind = "relation_level"
            elif lower_target.startswith(("transaction ", "virtualxid ", "virtual transaction")):
                lock_kind = "transaction_or_virtualxid"
            else:
                lock_kind = "other"
            line_epoch_us = postgres_log_epoch_us(line)
            phase = "unknown"
            if line_epoch_us is not None:
                prior = [sample for sample in phase_samples if sample[0] <= line_epoch_us]
                if prior and line_epoch_us - prior[-1][0] <= 1_000_000:
                    phase = prior[-1][1]
            if phase == "SNAPSHOT_FENCING" and lock_kind == "transaction_or_virtualxid":
                lock_kind = "snapshot_fencing_candidate"
            events.append({
                "application_name": app.lower(), "log_pid": log_pid,
                "waiter_pid": waiter_pid, "blocker_pid": None,
                "event": status.lower(), "mode": mode,
                "lock_target": target, "lock_kind": lock_kind,
                "wait_ms": float(duration), "phase": phase,
                "causality": "unknown", "timestamp_epoch_us": line_epoch_us,
            })
            if status.lower() == "still waiting":
                pending.setdefault((app.lower(), log_pid), []).append(len(events) - 1)
                pending_waits.setdefault((app.lower(), waiter_pid, mode.lower(), target.lower()), []).append(
                    len(events) - 1
                )
            elif status.lower() == "acquired":
                wait_key = (app.lower(), waiter_pid, mode.lower(), target.lower())
                wait_indices = pending_waits.get(wait_key, [])
                if wait_indices:
                    wait_index = wait_indices.pop(0)
                    if not wait_indices:
                        del pending_waits[wait_key]
                    events[wait_index]["completed_wait_ms"] = float(duration)
                    events[-1]["paired_wait"] = True
            continue
        detail = detail_pattern.search(line)
        if detail:
            log_pid, app, holders = detail.groups()
            pending_indices = pending.get((app.lower(), log_pid), [])
            if pending_indices:
                index = pending_indices.pop(0)
                blocker_pids = re.findall(r"\d+", holders)
                events[index]["blocker_pids"] = blocker_pids
                events[index]["blocker_pid"] = blocker_pids[0] if blocker_pids else None
    for event in events:
        blocker_pids = event.get("blocker_pids") or ([event["blocker_pid"]] if event["blocker_pid"] else [])
        blocker_apps = [pid_app.get(pid) for pid in blocker_pids]
        event["blocker_application_names"] = blocker_apps
        event["blocker_application_name"] = blocker_apps[0] if len(blocker_apps) == 1 else None
        if event["event"] == "acquired":
            event["causality"] = "completion_record" if event.get("paired_wait") else (
                "unattributed_writer_wait" if event["application_name"] == "ffavail-writer"
                else "not_source_writer"
            )
            continue
        if event["application_name"] != "ffavail-writer":
            event["causality"] = "not_source_writer"
            continue
        epoch_us = event.get("timestamp_epoch_us")
        matched_workers = [min(
            (sample for sample in worker_samples
             if sample[1] == blocker_pid and epoch_us is not None
             and abs(sample[0] - epoch_us) <= 1_000_000),
            key=lambda sample: abs(sample[0] - epoch_us) if epoch_us is not None else 0,
            default=None,
        ) for blocker_pid in blocker_pids]
        exact_workers = [sample for sample in matched_workers if sample is not None]
        if (blocker_pids and len(exact_workers) == len(blocker_pids)
                and len({(sample[2], sample[3]) for sample in exact_workers}) == 1):
            event["causality"] = "refresh_strategy_attributable"
            event["phase"] = exact_workers[0][2]
            event["shadow_build_id"] = exact_workers[0][3]
        elif blocker_pids and all(app == "ffavail-writer" for app in blocker_apps):
            event["causality"] = "writer_to_writer"
        elif any(app and "pg_trickle" in app for app in blocker_apps):
            event["causality"] = "shadow_induced_candidate"
        else:
            event["causality"] = "unattributed_writer_wait"
    return {
        "threshold_ms": LOCK_LOG_WAIT_THRESHOLD_MS,
        "waits": {
            name: {
                "events": len(samples),
                "max_logged_wait_ms": max(samples) if samples else None,
            }
            for name, samples in waits.items()
        },
        "method": "log_lock_waits events; PostgreSQL logs waits at or above deadlock_timeout",
        "events": events,
    }


def unrelated_stream_metrics(path: Path, run: int, refresh: dict[str, Any]) -> dict[str, Any]:
    started_us, finished_us = refresh.get("started_epoch_us"), refresh.get("finished_epoch_us")
    result = {
        "stream": f"other_{run}.other_st",
        "completed_refreshes_during_full": 0,
        "max_refresh_duration_during_full_ms": None,
        "max_completion_gap_during_full_ms": None,
        "history_rows": 0,
    }
    if not path.exists() or not isinstance(started_us, (int, float)) or not isinstance(finished_us, (int, float)):
        return result
    try:
        history = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return result
    if not isinstance(history, list):
        return result
    start = dt.datetime.fromtimestamp(started_us / 1_000_000, tz=dt.timezone.utc)
    finish = dt.datetime.fromtimestamp(finished_us / 1_000_000, tz=dt.timezone.utc)
    completions: list[dt.datetime] = []
    durations: list[float] = []
    for row in history:
        if not isinstance(row, dict) or row.get("pgt_schema") != f"other_{run}" or row.get("pgt_name") != "other_st":
            continue
        item = row.get("history")
        if not isinstance(item, dict) or item.get("status") != "COMPLETED":
            continue
        try:
            end = dt.datetime.fromisoformat(str(item["end_time"]).replace("Z", "+00:00"))
            duration = float(item["duration_ms"])
        except (KeyError, TypeError, ValueError):
            continue
        if start <= end <= finish:
            completions.append(end)
            durations.append(duration)
    completions.sort()
    boundaries = [start, *completions, finish]
    gaps = [(right - left).total_seconds() * 1000 for left, right in zip(boundaries, boundaries[1:])]
    result.update({
        "completed_refreshes_during_full": len(completions),
        "max_refresh_duration_during_full_ms": max(durations) if durations else None,
        "max_completion_gap_during_full_ms": max(gaps) if gaps else None,
        "history_rows": len(history),
    })
    return result


def availability_acceptance(
    rows: int,
    strategy: str,
    lock_metrics: dict[str, Any],
    lock_logs: dict[str, Any],
    unrelated: dict[str, Any],
    resource: dict[str, Any],
    workload: dict[str, Any],
    sql_errors: list[dict[str, str]],
) -> dict[str, Any]:
    if rows < 25_000_000:
        return {"assessed": False, "status": "NOT_ASSESSED", "passed": True,
                "reason": "reduced-scale runs are smoke evidence only"}

    lock_samples = lock_metrics.get("sampler_samples", 0)
    waits = lock_metrics
    logged = lock_logs.get("waits", {})
    silver_reader = waits.get("silver_reader_wait_ms", {})
    reader_logs = logged.get("silver_reader", {})
    source_logs = logged.get("source_writer", {})
    all_source_events = [event for event in lock_logs.get("events", [])
                         if event.get("application_name") == "ffavail-writer"
                         and (event.get("event") == "still waiting"
                              or (event.get("event") == "acquired" and not event.get("paired_wait")))]
    source_observed = (waits.get("source_writer_wait_ms", {}).get("samples", 0) > 0
                       or bool(all_source_events))
    reader_observed = silver_reader.get("samples", 0) > 0 or reader_logs.get("events", 0) > 0
    resource_freshness = resource.get("silver_staleness_ms", {})
    gold_freshness = resource.get("gold_refresh_age_ms", {})
    checks = {
        "lock_monitor_sampled": lock_samples > 0,
        "source_writer_and_readers_ran": all(
            workload.get(key, 0) > 0
            for key in ("source_writer_transactions", "silver_reader_transactions", "gold_reader_transactions")
        ),
        "unrelated_stream_completed_during_full": unrelated.get("completed_refreshes_during_full", 0) > 0,
        "freshness_was_sampled": resource_freshness.get("samples", 0) > 0 and gold_freshness.get("samples", 0) > 0,
        "workload_has_no_sql_errors": not sql_errors,
    }
    if strategy == "shadow":
        by_causality = waits.get("source_writer_wait_by_causality", {})
        classifications = lock_metrics.get("diagnostic_classification", {}).get("causality", {})
        sampled_strategy = by_causality.get("refresh_strategy_attributable", {}).get("phases", {})
        sampled_candidates = sum(classifications.get(name, {}).get("sample_rows", 0)
                                 for name in ("shadow_induced_candidate", "unattributed_writer_wait"))
        classified_sample_rows = sum(bucket.get("sample_rows", 0)
                                     for bucket in classifications.values())
        source_wait_events = [event for event in all_source_events
                              if event.get("causality") != "writer_to_writer"]
        strategy_events = [event for event in source_wait_events
                           if event.get("causality") == "refresh_strategy_attributable"]
        uncertain_events = [event for event in source_wait_events
                            if event.get("causality") in {
                                "shadow_induced_candidate", "unattributed_writer_wait", "unknown"
                            }]
        phase_failures: list[str] = []
        uncertainty: list[str] = []
        for phase, stats in sampled_strategy.items():
            if phase == "SNAPSHOT_FENCING":
                if stats.get("max_ms") is not None and stats["max_ms"] >= 100:
                    phase_failures.append("sampled SNAPSHOT_FENCING wait reached 100 ms")
            elif phase in {"BUILDING", "INDEXING", "CATCHING_UP", "STAGING_DIFF", "CUTOVER"}:
                if stats.get("samples", 0) > 0:
                    phase_failures.append(f"sampled refresh-attributable wait during {phase}")
            elif stats.get("samples", 0) > 0:
                uncertainty.append(f"refresh-attributable sample has ungoverned phase {phase}")
        for event in strategy_events:
            phase = event.get("phase", "unknown")
            duration = event.get("completed_wait_ms", event.get("wait_ms"))
            if phase == "SNAPSHOT_FENCING":
                if duration is not None and duration >= 100:
                    phase_failures.append("logged SNAPSHOT_FENCING wait reached 100 ms")
                elif event.get("completed_wait_ms") is None:
                    uncertainty.append("SNAPSHOT_FENCING wait has no completion log")
            elif phase in {"BUILDING", "INDEXING", "CATCHING_UP", "STAGING_DIFF", "CUTOVER"}:
                phase_failures.append(f"logged refresh-attributable wait during {phase}")
            else:
                uncertainty.append(f"refresh-attributable log has ungoverned phase {phase}")
        if sampled_candidates:
            uncertainty.append("one or more sampled source-writer waits lack exact refresh attribution")
        if waits.get("source_writer_wait_ms", {}).get("samples", 0) and not classified_sample_rows:
            uncertainty.append("sampled source-writer waits have no attribution records")
        if uncertain_events:
            uncertainty.append("one or more logged source-writer waits lack exact refresh attribution")
        checks["refresh_attributable_source_wait_thresholds"] = not phase_failures
        checks["source_wait_attribution_complete"] = not uncertainty
        checks["silver_reader_wait_below_50ms"] = (
            silver_reader.get("max_ms") is None
            and reader_logs.get("max_logged_wait_ms") is None
        )
        ordinary_samples = classifications.get("writer_to_writer", {})
        ordinary_events = [event for event in all_source_events
                           if event.get("causality") == "writer_to_writer"]
        source_contention = {
            "writer_to_writer_sample_rows": ordinary_samples.get("sample_rows", 0),
            "writer_to_writer_phases": ordinary_samples.get("phases", []),
            "writer_to_writer_log_events": len(ordinary_events),
            "writer_to_writer_completed_log_events": sum(
                event.get("completed_wait_ms") is not None for event in ordinary_events
            ),
            "writer_to_writer_uncompleted_log_events": sum(
                event.get("completed_wait_ms") is None for event in ordinary_events
            ),
            "writer_to_writer_log_wait_ms": distribution([
                float(event.get("completed_wait_ms", event.get("wait_ms", 0)))
                for event in ordinary_events
            ]),
        }
    else:
        checks["locked_control_observed_source_writer_wait"] = source_observed
        checks["locked_control_observed_silver_reader_wait"] = reader_observed
        source_contention = {"observed_source_writer_wait": source_observed}
        phase_failures = []
        uncertainty = []
    failed_checks = [name for name, passed in checks.items()
                     if not passed and name != "source_wait_attribution_complete"]
    status = ("FAIL" if failed_checks or phase_failures else
              "INCONCLUSIVE" if uncertainty else "PASS")
    return {
        "assessed": True,
        "status": status,
        "passed": status == "PASS",
        "checks": checks,
        "reader_wait_limit_ms": SILVER_READER_WAIT_LIMIT_MS,
        "source_writer_limits_ms": {
            "SNAPSHOT_FENCING": "<100",
            "BUILDING": 0, "INDEXING": 0, "CATCHING_UP": 0,
            "STAGING_DIFF": 0, "CUTOVER": 0,
        },
        "source_writer_contention": source_contention,
        "source_writer_attribution_uncertainties": uncertainty,
        "source_writer_threshold_failures": phase_failures,
        "lock_sampler_interval_ms": lock_metrics.get("observed_sample_interval_ms"),
        "lock_log_wait_threshold_ms": lock_logs.get("threshold_ms"),
        "note": "Refresh-strategy waits use the phase thresholds. Ordinary writer-to-writer waits are reported separately; candidate and unattributed waits make the result inconclusive. Raw PostgreSQL logs and lock samples retain waiter, blocker, relation, and phase evidence.",
    }


def host_disk_stats(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"samples": 0}
    samples = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not samples:
        return {"samples": 0}
    free = [int(row["free_bytes"]) for row in samples]
    total = [int(row["total_bytes"]) for row in samples]
    return {
        "samples": len(samples),
        "peak_used_bytes": max(size - available for size, available in zip(total, free)),
        "used_growth_from_first_sample_bytes": free[0] - min(free),
        "minimum_free_bytes": min(free),
        "method": "host filesystem free-space samples for the PostgreSQL data mount, every 2 seconds",
    }


def disk_samples_between(path: Path, start_at: str, end_at: str) -> int:
    start = dt.datetime.fromisoformat(start_at)
    end = dt.datetime.fromisoformat(end_at)
    count = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            sampled_at = dt.datetime.fromisoformat(json.loads(line)["sampled_at"])
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            continue
        count += start <= sampled_at <= end
    return count


def plan_witnesses(
    log_slice: bytes, *, silver_schema: str | None = None, silver_pgt_id: int | None = None,
    gold_schema: str | None = None, gold_pgt_id: int | None = None,
    start_epoch_us: int | None = None, end_epoch_us: int | None = None,
    shadow_build: bool = False,
) -> dict[str, Any]:
    text = log_slice.decode("utf-8", errors="replace")
    event_start = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ .*?LOG: +duration: .*? plan:")
    timestamp_start = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ ")
    raw_events: list[tuple[str, str, str]] = []
    current: list[str] = []
    current_app = ""
    for line in text.splitlines():
        if event_start.match(line):
            if current:
                raw_events.append((current_timestamp, "\n".join(current), current_app))
            current = [line.split("plan:", 1)[1]]
            current_timestamp = timestamp_start.match(line).group(0).rstrip()
            app_match = re.search(r"\bapp=([^ ]*)", line)
            current_app = app_match.group(1) if app_match else ""
        elif current and timestamp_start.match(line):
            raw_events.append((current_timestamp, "\n".join(current), current_app))
            current = []
            current_timestamp = ""
            current_app = ""
        elif current:
            current.append(line)
    if current:
        raw_events.append((current_timestamp, "\n".join(current), current_app))

    events: list[dict[str, Any]] = []
    decoder = json.JSONDecoder()
    for timestamp, raw, app in raw_events:
        start = raw.find("{")
        if start < 0:
            continue
        try:
            record, _ = decoder.raw_decode(raw[start:])
        except json.JSONDecodeError:
            continue
        plan = record.get("Plan", {})
        def plan_totals(node: dict[str, Any]) -> tuple[int, int]:
            reads = int(node.get("Temp Read Blocks", 0) or 0)
            writes = int(node.get("Temp Written Blocks", 0) or 0)
            for child in node.get("Plans", []):
                child_reads, child_writes = plan_totals(child)
                reads += child_reads
                writes += child_writes
            return reads, writes

        temp_read_blocks, temp_written_blocks = plan_totals(plan)
        plan_text = json.dumps(plan)
        index_names = re.findall(r'"Index Name":\s*"([^"]+)"', plan_text)
        query = record.get("Query Text", "")
        timestamp_epoch_us = int(
            dt.datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S.%f")
            .replace(tzinfo=dt.timezone.utc).timestamp() * 1_000_000
        )
        if start_epoch_us is not None and timestamp_epoch_us < start_epoch_us:
            continue
        if end_epoch_us is not None and timestamp_epoch_us > end_epoch_us:
            continue
        events.append({
            "query": query if isinstance(query, str) else "",
            "application_name": app,
            "actual": "Actual Total Time" in plan_text,
            "buffers": "Shared Hit Blocks" in plan_text or "Shared Read Blocks" in plan_text,
            "index_names": index_names,
            "row_id_index": any("row_id_idx" in name or "row_probe" in name for name in index_names),
            "execution_time_ms": plan.get("Actual Total Time"),
            "actual_rows": plan.get("Actual Rows"),
            "temp_read_blocks": temp_read_blocks,
            "temp_written_blocks": temp_written_blocks,
            "shared_hit_blocks": int(plan.get("Shared Hit Blocks", 0) or 0),
            "shared_read_blocks": int(plan.get("Shared Read Blocks", 0) or 0),
        })

    def is_silver_delta(query: str) -> bool:
        return bool(silver_pgt_id is not None and f'__pgt_delta_{silver_pgt_id}' in query)

    def is_gold_delta(query: str) -> bool:
        return bool(gold_pgt_id is not None and f'__pgt_delta_{gold_pgt_id}' in query)

    def is_silver_merge(query: str) -> bool:
        return bool(silver_schema and f'MERGE INTO "{silver_schema}"."umsatzstatistik"' in query)

    def is_locked_full_insert(query: str) -> bool:
        return bool(silver_schema and re.search(
            rf'\bINSERT\s+INTO\s+"{re.escape(silver_schema)}"\."umsatzstatistik"',
            query, re.IGNORECASE,
        ))

    def is_gold_merge(query: str) -> bool:
        return bool(gold_schema and f'MERGE INTO "{gold_schema}"."umsatz_kunde_monat"' in query)

    def is_shadow_apply(query: str) -> bool:
        return bool(silver_pgt_id is not None and re.search(
            rf'"__pgt_shadow_{silver_pgt_id}_\d+"', query
        ))

    def is_shadow_bulk(query: str) -> bool:
        return bool(
            re.search(r'\bINSERT\s+INTO\s+"[^"]+"\."__pgt_shadow_[^"]+"', query, re.IGNORECASE)
            and "__pgt_delta_" not in query
            and "changes_" not in query
            and "__pgt_bound_" not in query
        )

    def is_cdc_stage(query: str) -> bool:
        return bool(silver_pgt_id is not None and re.search(
            rf'\bCREATE\s+TEMP\s+TABLE\s+pg_temp\."__pgt_cdc_{silver_pgt_id}_',
            query, re.IGNORECASE,
        ))

    def uses_bounded_source(query: str) -> bool:
        return "pgtrickle._bounded_stage_scan" in query

    def is_delta_materialization(query: str) -> bool:
        return bool(silver_pgt_id is not None and re.search(
            rf'\bINSERT\s+INTO\s+pg_temp\."__pgt_delta_{silver_pgt_id}"',
            query, re.IGNORECASE,
        ))

    silver_differential = [
        e for e in events
        if is_silver_delta(e["query"]) or is_silver_merge(e["query"])
    ]
    gold_differential = [
        e for e in events
        if is_gold_delta(e["query"]) or is_gold_merge(e["query"])
    ]
    phase_events = {
        "bulk_build": [
            e for e in events if is_shadow_bulk(e["query"])
            and "__pgt_shadow_diff_" not in e["query"]
        ],
        "catch_up": [
            e for e in events
            if is_silver_delta(e["query"])
            or "__pgt_cdc_" in e["query"]
            or (is_shadow_apply(e["query"]) and not is_shadow_bulk(e["query"]))
        ] if shadow_build else [],
        "downstream_diff_staging": [e for e in events if "__pgt_shadow_diff_" in e["query"]],
        "differential_refresh": silver_differential + gold_differential,
        "silver_differential_refresh": silver_differential,
        "gold_differential_refresh": gold_differential,
        "locked_full_refresh": [e for e in events
                                if e["application_name"] == "ffavail-locked-full"
                                and is_locked_full_insert(e["query"])],
    }
    catchup_plans = [event for event in phase_events["catch_up"]]
    catchup_plan_details = {
        "cdc_staging": [event for event in catchup_plans if is_cdc_stage(event["query"])],
        "delta_evaluation_and_materialization": [event for event in catchup_plans if is_delta_materialization(event["query"])],
        "bounded_source_dvm_plans": [event for event in catchup_plans if uses_bounded_source(event["query"])],
        "shadow_application": [event for event in catchup_plans
                                if is_shadow_apply(event["query"]) and not is_shadow_bulk(event["query"])],
    }
    return {
        "auto_explain_plan_records": len(events),
        "phase_plan_records": {phase: len(items) for phase, items in phase_events.items()},
        "actual_analyze_buffer_plan_records": {
            phase: sum(event["actual"] and event["buffers"] for event in items)
            for phase, items in phase_events.items()
        },
        "row_id_index_plan_records": {
            phase: sum(event["row_id_index"] for event in items)
            for phase, items in phase_events.items()
        },
        "plan_examples": {
            phase: next(({
                "query": event["query"][:500], "execution_time_ms": event["execution_time_ms"],
                "indexes": event["index_names"], "actual": event["actual"], "buffers": event["buffers"],
            } for event in items if event["actual"] and event["buffers"]), None)
            for phase, items in phase_events.items()
        },
        "catchup_plan_details": catchup_plan_details,
        "phase_evidence_method": "auto_explain JSON Query Text matched to shadow target, staged delta, diff table, and refresh target relations within the refresh time window; raw server log retained",
        "shadow_relation_mentions": text.count("__pgt_shadow_"),
        "shadow_diff_relation_mentions": text.count("__pgt_shadow_diff_"),
        "bounded_source_dvm_plan_records": sum(uses_bounded_source(event["query"]) for event in catchup_plans),
        "actual_buffer_plan_markers": text.count("Shared Hit Blocks") + text.count("Shared Read Blocks"),
        "raw_log_file": "../postgres-server.log.gz",
        "note": "auto_explain is configured with nested statements, ANALYZE, BUFFERS, and JSON; inspect the raw log for per-phase plans.",
    }


def compress_raw_artifacts(out: Path) -> None:
    for path in out.rglob("*"):
        if not path.is_file() or path.name.endswith(".gz"):
            continue
        pgbench_sample = "pgbench" in path.parts and (not path.suffix or path.suffix[1:].isdigit())
        if path.suffix not in {".log", ".tsv", ".jsonl"} and not pgbench_sample:
            continue
        compressed = path.with_name(path.name + ".gz")
        partial = compressed.with_name(compressed.name + ".partial")
        with path.open("rb") as source, partial.open("wb") as raw_target:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw_target, mtime=0) as target:
                shutil.copyfileobj(source, target)
        os.replace(partial, compressed)
        path.unlink()


def write_runner_phase(case_dir: Path, phase: str) -> None:
    marker = case_dir / "runner-state.json"
    temporary = marker.with_suffix(".tmp")
    try:
        temporary.write_text(json.dumps({"phase": phase, "updated_at": utc_now()}) + "\n", encoding="utf-8")
        temporary.replace(marker)
    except OSError as exc:
        print(f"WARNING: runner lifecycle marker could not be updated: {exc}", file=sys.stderr)


def host_hardware(data_dir: Path, image: str, container: str) -> dict[str, Any]:
    info = command(["docker", "info", "--format", "{{json .}}"], check=False)
    try:
        docker = json.loads(info.stdout)
    except json.JSONDecodeError:
        docker = {}
    details: dict[str, Any] = {
        "captured_at": utc_now(), "platform": platform.platform(), "machine": platform.machine(),
        "processor": platform.processor(), "logical_cpus": os.cpu_count(), "hostname": socket.gethostname(),
        "data_mount_free_bytes_before": shutil.disk_usage(data_dir).free,
        "data_mount_total_bytes": shutil.disk_usage(data_dir).total,
        "image": image,
        "docker_server_version": docker.get("ServerVersion"),
        "docker_ncpu": docker.get("NCPU"), "docker_mem_total": docker.get("MemTotal"),
        "docker_disk_image": docker_disk_image_stats(),
    }
    storage_summary = command(["docker", "system", "df"], check=False)
    details["docker_storage_summary"] = storage_summary.stdout.strip() if storage_summary.returncode == 0 else None
    if sys.platform == "darwin":
        for key, name in [("physical_cpus", "hw.physicalcpu"), ("logical_cpus_sysctl", "hw.logicalcpu"), ("memory_bytes", "hw.memsize")]:
            result = command(["sysctl", "-n", name], check=False)
            details[key] = result.stdout.strip() if result.returncode == 0 else None
    else:
        try:
            details["memory_bytes"] = next(int(line.split()[1]) * 1024 for line in Path("/proc/meminfo").read_text().splitlines() if line.startswith("MemTotal:"))
        except (OSError, StopIteration, ValueError):
            details["memory_bytes"] = None
    inspect = command(["docker", "inspect", container], check=False)
    details["container_inspect"] = (
        redact_container_inspect(json.loads(inspect.stdout)[0])
        if inspect.returncode == 0 else None
    )
    return details


def write_report_append(summary: dict[str, Any], command_line: str) -> None:
    rows = summary.get("runs", [])
    artifact = summary["artifact_path"]
    hardware = summary.get("hardware_specs", {})
    settings_links = [f"[`{run['strategy']}/{run['mode']}`](../{run['artifact_path']}/pg-settings.json)"
                      for run in rows if run.get("artifact_path")]
    run_config_links = [f"[`{run['strategy']}/{run['mode']}`](../{run['artifact_path']}/summary.json)"
                        for run in rows if run.get("artifact_path")]
    lines = ["", f"### Harness run {summary['run_id']} ({summary['started_at']})", "",
             f"- Dataset: `{summary['rows']}` rows; workloads: `{summary['mode']}`; seed: `{summary['seed']}`.",
             f"- Commit: `{summary['commit_sha']}`; source diff SHA256: `{summary.get('source_diff_sha256', 'unavailable')}`; runner SHA256: `{summary.get('runner_sha256', 'unavailable')}`; image ID: `{summary.get('image_id', 'unavailable')}`; PostgreSQL: `{summary.get('pg_version', 'not verified')}`; silver size: `{summary.get('silver_bytes', 'unavailable')}` bytes.",
             f"- Hardware: `{hardware.get('platform')}` `{hardware.get('machine')}`; {hardware.get('logical_cpus')} logical CPUs; {hardware.get('memory_bytes')} host RAM bytes; Docker {hardware.get('docker_server_version')} ({hardware.get('docker_ncpu')} CPUs, {hardware.get('docker_mem_total')} RAM bytes). [Full hardware capture](../{artifact}/hardware.json).",
             f"- Runtime PostgreSQL settings: {', '.join(settings_links)}.",
             f"- Per-attempt workload configuration and raw measurements: {', '.join(run_config_links)}.",
             f"- Qualification result: **{summary['qualification_status']}**.",
             f"- Availability denominator: `{summary.get('availability', {})}`; all attempted strategy runs are counted, including failures.",
             f"- Reproduction: `{command_line}`.",
             f"- Raw artifacts: [`{summary['artifact_path']}`](../{summary['artifact_path']}).", "",
             "| Mode | Strategy | Outcome | Refresh ms | Silver reader p99 ms | Writer p99 ms | Exact oracle | Differential cycles | #1552 temp copies | #1552 gold staged |",
             "|---|---|---:|---:|---:|---:|---|---:|---:|---|"]
    for run in rows:
        lat = run.get("latencies_ms", {})
        rows_result = run.get("differential_cycles", {}).get("differential_cycles", {})
        cycles = run.get("differential_cycles", {})
        lines.append("| {mode} | {strategy} | {outcome} | {refresh} | {reader} | {writer} | {oracle} | silver {silver}/gold {gold} | {copies} | {bounded} |".format(
            mode=run.get("mode"), strategy=run.get("strategy"), outcome=run.get("outcome"),
            refresh=run.get("refresh", {}).get("elapsed_ms", "n/a"),
            reader=lat.get("reader_silver", {}).get("p99_ms", "n/a"),
            writer=lat.get("writer", {}).get("p99_ms", "n/a"),
            oracle=("both" if run.get("oracle_immediate", {}).get("passed") and run.get("oracle_after_five_cycles", {}).get("passed") else "failed/missing"),
            silver=rows_result.get("silver", 0), gold=rows_result.get("gold", 0),
            copies=cycles.get("bounded_temp_copy_call_delta", "n/a"),
            bounded=cycles.get("gold_bounded_sources_staged_by_cycle", "n/a")))
        refresh = run.get("refresh", {})
        latest = refresh.get("latest", {})
        locks = run.get("lock_metrics", {})
        resources = run.get("resource_metrics", {})
        catchup = run.get("catchup_telemetry", {})

        def short_latency(name: str) -> str:
            values = lat.get(name, {})
            return "p50/p95/p99/max=" + "/".join(str(values.get(key, "n/a")) for key in ("p50_ms", "p95_ms", "p99_ms", "max_ms"))

        lines.append(
            f"- `{run.get('mode')}/{run.get('strategy')}` latency ms: writer {short_latency('writer')}; "
            f"silver reader {short_latency('reader_silver')}; gold reader {short_latency('reader_gold')}; "
            f"unrelated writer {short_latency('other_writer')}. Lock queue p95 ms: "
            f"writer {locks.get('source_writer_wait_ms', {}).get('p95_ms', 'n/a')}, "
            f"silver reader {locks.get('silver_reader_wait_ms', {}).get('p95_ms', 'n/a')}, "
            f"gold reader {locks.get('gold_reader_wait_ms', {}).get('p95_ms', 'n/a')}; "
            f"lock hold p95 ms: source {locks.get('source_share_lock_hold_ms', {}).get('p95_ms', 'n/a')}, "
            f"target {locks.get('silver_access_exclusive_lock_hold_ms', {}).get('p95_ms', 'n/a')}; "
            f"commit ms: {refresh.get('commit_ms', latest.get('cutover_commit_ms', 'n/a'))}; "
            f"freshness p95 ms: silver {resources.get('silver_staleness_ms', {}).get('p95_ms', 'n/a')}, "
            f"gold {resources.get('gold_refresh_age_ms', {}).get('p95_ms', 'n/a')}; "
            f"WAL bytes {resources.get('wal_generated_bytes', 'n/a')}; peak DB+WAL bytes "
            f"{resources.get('peak_database_plus_wal_bytes', 'n/a')}; retention pin growth bytes "
            f"{resources.get('retention_pin_growth', {}).get('buffer_bytes_over_first_sample', 'n/a')}; "
            f"temp bytes/files {resources.get('temp_bytes_generated', 'n/a')}/{resources.get('temp_files_generated', 'n/a')}; "
            f"host disk minimum free bytes {run.get('host_disk_metrics', {}).get('minimum_free_bytes', 'n/a')}; "
            f"unrelated completed refreshes {resources.get('unrelated_stream_progress', {}).get('completed_refreshes_during_sampling', 'n/a')}; "
            f"EXPLAIN/ANALYZE/BUFFERS records {run.get('refresh_plan_evidence', {}).get('auto_explain_plan_records', 0)} refresh, "
            f"{run.get('differential_plan_evidence', {}).get('auto_explain_plan_records', 0)} differential; "
            f"shadow stage queue/hold ms: snapshot {latest.get('snapshot_queue_ms', 'n/a')}/{latest.get('snapshot_hold_ms', 'n/a')}, "
            f"cutover {latest.get('cutover_queue_ms', 'n/a')}/{latest.get('cutover_hold_ms', 'n/a')}; "
            f"bulk/index/catch-up/diff stage ms: {latest.get('bulk_build_ms', 'n/a')}/"
            f"{latest.get('index_build_ms', 'n/a')}/{latest.get('catchup_total_ms', 'n/a')}/"
            f"{latest.get('diff_stage_ms', 'n/a')}; actual EXPLAIN/ANALYZE/BUFFERS bulk/catch-up/diff-stage/differential plans: "
            f"{run.get('refresh_plan_evidence', {}).get('actual_analyze_buffer_plan_records', {}).get('bulk_build', 0)}/"
            f"{run.get('refresh_plan_evidence', {}).get('actual_analyze_buffer_plan_records', {}).get('catch_up', 0)}/"
            f"{run.get('refresh_plan_evidence', {}).get('actual_analyze_buffer_plan_records', {}).get('downstream_diff_staging', 0)}/"
            f"{run.get('differential_plan_evidence', {}).get('actual_analyze_buffer_plan_records', {}).get('differential_refresh', 0)}; catch-up row-id index plans "
            f"{run.get('refresh_plan_evidence', {}).get('row_id_index_plan_records', {}).get('catch_up', 0)}; later silver/gold differential plans "
            f"{run.get('differential_plan_evidence', {}).get('actual_analyze_buffer_plan_records', {}).get('silver_differential_refresh', 0)}/"
            f"{run.get('differential_plan_evidence', {}).get('actual_analyze_buffer_plan_records', {}).get('gold_differential_refresh', 0)}."
        )
        availability = run.get("availability_acceptance", {})
        unrelated = run.get("unrelated_stream_metrics", {})
        lines.append(
            f"- Availability gates: assessed `{availability.get('assessed')}`, status `{availability.get('status', 'unknown')}`, "
            f"passed `{availability.get('passed')}`, checks `{availability.get('checks', {})}`; "
            f"source-writer attribution `{availability.get('source_writer_contention', {})}`, "
            f"uncertainties `{availability.get('source_writer_attribution_uncertainties', [])}`; "
            f"source writer lock-log events `{run.get('lock_wait_log_metrics', {}).get('waits', {}).get('source_writer', {}).get('events', 'n/a')}`, "
            f"silver reader lock-log events `{run.get('lock_wait_log_metrics', {}).get('waits', {}).get('silver_reader', {}).get('events', 'n/a')}`; "
            f"unrelated refreshes during measured FULL `{unrelated.get('completed_refreshes_during_full', 'n/a')}`, "
            f"max refresh duration `{unrelated.get('max_refresh_duration_during_full_ms', 'n/a')} ms`, "
            f"max completion gap `{unrelated.get('max_completion_gap_during_full_ms', 'n/a')} ms`."
        )
        if catchup:
            lines.append(
                f"- Shadow catch-up telemetry: worker max rounds `{(catchup.get('worker_configuration') or {}).get('max_rounds', 'unreported')}`; "
                f"rounds captured `{catchup.get('round_count', 0)}`; staged CDC estimate `{catchup.get('cdc_input_rows_estimate_total', 0)}`; "
                f"applied delta rows `{catchup.get('applied_delta_rows_total', 0)}`; termination `{catchup.get('termination', {})}`; "
                f"round details: [`round-metrics.json`](../{run.get('artifact_path')}/round-metrics.json)."
            )
        for checkpoint in ("oracle_immediate", "oracle_after_five_cycles"):
            oracle = run.get(checkpoint, {})
            if oracle.get("silver") and oracle.get("gold"):
                def diff_counts(label: str) -> str:
                    item = oracle[label]
                    internal = item.get("internal_state_different_rows_by_column", {})
                    unequal = ",".join(name for name, count in internal.items() if count) or "none"
                    raw_internal = item.get("raw_internal_state_different_rows_by_column", {})
                    if item.get("component_diagnostics_run"):
                        raw_unequal = ",".join(name for name, count in raw_internal.items() if count) or "none"
                    else:
                        raw_unequal = "skipped after exact match"
                    return (f"{label}(user={item.get('user_column_different_rows')}, "
                            f"rowid={item.get('row_identity_different_rows')}, "
                            f"all={item.get('different_rows')}, internal={unequal}, raw-json={raw_unequal})")
                lines.append(f"- Exact-frontier oracle `{checkpoint}`: {diff_counts('silver')}; {diff_counts('gold')}; passed `{oracle.get('passed')}`.")
            elif oracle.get("error"):
                lines.append(f"- Exact-frontier oracle `{checkpoint}` failed: `{oracle['error']}`.")
        if run.get("strategy") == "shadow":
            refresh = run.get("refresh") or {}
            probe = refresh.get("catchup_probe") or {}
            if probe:
                lines.append(
                    f"- Shadow catch-up witness: `{probe.get('state')}`; "
                    f"after baseline frontier `{probe.get('after_baseline_frontier', False)}`; "
                    f"result `{probe.get('result') or probe.get('error') or probe.get('reason', '')}`."
                )
            if refresh.get("state") != "COMPLETED":
                latest = refresh.get("latest", {})
                state = refresh.get("state", "NOT_STARTED" if not refresh else "UNKNOWN")
                lines.append(f"- Shadow attempt `{run.get('run_id')}`: `{state}`; build `{refresh.get('build_id', 'not created')}`; error `{latest.get('error_code') or refresh.get('error') or run.get('error') or 'none recorded'}`; details: `{latest.get('error_detail', '')}`.")
    lines.extend(["", "This run is recorded as observed. Failed, deferred, aborted, and incomplete attempts are included.", ""])
    with PLAN.open("a", encoding="utf-8") as report:
        report.write("\n".join(lines))


def self_check() -> None:
    assert not docker_memory_exceeds_cap(None)
    assert not docker_memory_exceeds_cap(CONTAINER_MEMORY_BYTES - 1)
    assert not docker_memory_exceeds_cap(CONTAINER_MEMORY_BYTES)
    assert docker_memory_exceeds_cap(CONTAINER_MEMORY_BYTES + 1)
    assert memory_gate_override_authorized(ROWS[-1], "insert", "shadow", "q", "q", "q")
    assert not memory_gate_override_authorized(ROWS[-1], "mixed", "shadow", "q", "q", "q")
    assert not memory_gate_override_authorized(ROWS[-1], "insert", "locked", "q", "q", "q")
    assert not memory_gate_override_authorized(ROWS[-1] - 1, "insert", "shadow", "q", "q", "q")
    assert not memory_gate_override_authorized(ROWS[-1], "insert", "shadow", "q", "q", "other")
    assert classify_memory_gate_blockers(["Docker total memory short", "Docker VM MemAvailable short"], True) == (
        ["Docker total memory short", "Docker VM MemAvailable short"], [], True,
    )
    assert classify_memory_gate_blockers(["Docker total memory short", "disk short"], True) == (
        ["Docker total memory short"], ["disk short"], False,
    )
    assert not classify_memory_gate_blockers(["Docker total memory short"], False)[2]
    assert linux_mem_available_bytes("MemTotal: 10 kB\nMemAvailable: 7 kB\n") == 7 * 1024
    try:
        linux_mem_available_bytes("MemTotal: 10 kB\n")
    except RunError:
        pass
    else:
        raise AssertionError("missing Docker VM MemAvailable was accepted")
    startup_names = [item.partition("=")[0] for item in QUALIFICATION_STARTUP_SETTINGS]
    startup_profile = {
        "settings": dict(QUALIFICATION_STARTUP_PROFILE),
        "sources": {name: "command line" for name in startup_names},
        "time_units": {"auto_explain.log_min_duration": "ms", "deadlock_timeout": "ms"},
    }
    assert validate_qualification_startup_profile(startup_profile) == QUALIFICATION_STARTUP_PROFILE
    assert qualification_startup_settings()[-1] == f"pg_trickle.shadow_max_diff_rows={DEFAULT_DIFF_IMAGE_LIMIT}"
    assert qualification_startup_settings(LARGE_DIFF_IMAGE_LIMIT)[-1] == (
        f"pg_trickle.shadow_max_diff_rows={LARGE_DIFF_IMAGE_LIMIT}"
    )
    assert is_immutable_image_id("sha256:" + "a" * 64)
    assert not is_immutable_image_id("pg_trickle_e2e:latest")
    safe_inspect = redact_container_inspect({
        "Config": {"Env": ["POSTGRES_PASSWORD=secret"], "Args": ["--token secret"]},
        "ConnectionInfo": "password=secret",
    })
    assert "Env" not in safe_inspect["Config"]
    assert safe_inspect["ConnectionInfo"] == "<redacted>"
    assert "secret" not in json.dumps(safe_inspect)
    safe_settings = redact_pg_settings({
        "primary_conninfo": {"setting": "host=db password=" + "redaction-fixture", "source": "configuration file"},
        "restore_command": {"setting": "fetch --token secret", "source": "configuration file"},
        "application_name": {"setting": "password=secret client", "source": "default"},
        "application_name_uri": {"setting": "postgresql://user:" + "redaction-fixture" + "@host/db", "source": "default"},
    })
    assert "secret" not in json.dumps(safe_settings)
    with tempfile.TemporaryDirectory() as temporary:
        raw = Path(temporary) / "host-disk-samples.jsonl"
        raw.write_text('{"free_bytes":123}\n', encoding="utf-8")
        compress_raw_artifacts(Path(temporary))
        compressed = raw.with_name(raw.name + ".gz")
        assert not raw.exists() and compressed.exists()
        with gzip.open(compressed, "rt", encoding="utf-8") as source:
            assert source.read() == '{"free_bytes":123}\n'
        assert not compressed.with_name(compressed.name + ".partial").exists()
    for key, value in (
        ("work_mem_bytes", QUALIFICATION_STARTUP_PROFILE["work_mem_bytes"] + 1024),
        ("auto_explain_log_min_duration_ms", 10_000),
    ):
        invalid = {**startup_profile, "settings": {**QUALIFICATION_STARTUP_PROFILE, key: value}}
        try:
            validate_qualification_startup_profile(invalid)
        except RunError:
            pass
        else:
            raise AssertionError(f"unintended startup value was accepted: {key}={value}")
    for key, value in (
        ("shared_buffers", "configuration file"),
        ("deadlock_timeout", "s"),
    ):
        invalid = {**startup_profile}
        if key == "deadlock_timeout":
            invalid["time_units"] = {**startup_profile["time_units"], key: value}
        else:
            invalid["sources"] = {**startup_profile["sources"], key: value}
        try:
            validate_qualification_startup_profile(invalid)
        except RunError:
            pass
        else:
            raise AssertionError(f"unintended startup metadata was accepted: {key}={value}")
    try:
        validate_qualification_startup_profile({"settings": None})
    except RunError:
        pass
    else:
        raise AssertionError("missing startup profile was accepted")

    expected_sources = {
        "max_catchup_rounds": "command line", "max_build_duration_s": "command line",
        "max_pin_buffer_bytes": "command line", "max_diff_rows": "command line",
    }

    def observed_profile() -> dict[str, Any]:
        return {
            "profile": dict(QUALIFICATION_PROFILE),
            "pin_buffer_setting_text": "17179900000",
            "profile_sources": dict(expected_sources),
        }

    valid_profile = observed_profile()
    assert validate_qualification_profile(valid_profile) == (
        QUALIFICATION_PROFILE, "17179900000", expected_sources,
    )
    assert validate_qualification_profile(
        {**valid_profile, "profile": {**QUALIFICATION_PROFILE, "max_diff_rows": LARGE_DIFF_IMAGE_LIMIT}},
        LARGE_DIFF_IMAGE_LIMIT,
    )[0]["max_diff_rows"] == LARGE_DIFF_IMAGE_LIMIT

    def reject_profile(changes: dict[str, Any] | None = None, **metadata: Any) -> str:
        observed = observed_profile()
        observed["profile"].update(changes or {})
        observed.update(metadata)
        try:
            validate_qualification_profile(observed)
        except RunError as exc:
            return str(exc)
        raise AssertionError(f"invalid qualification profile was accepted: {observed}")

    assert "exceeds" in reject_profile({"max_pin_buffer_bytes": PIN_BUFFER_LIMIT_BYTES + 1})
    assert "mismatch" in reject_profile({"max_pin_buffer_bytes": PIN_BUFFER_LIMIT_BYTES - 1})
    assert "mismatch" in reject_profile({"max_pin_buffer_bytes": PIN_BUFFER_LIMIT_BYTES // 2})
    assert "mismatch" in reject_profile({"max_catchup_rounds": 19})
    assert "mismatch" in reject_profile({"max_catchup_rounds": 21})
    assert "mismatch" in reject_profile({"max_no_progress_rounds": 4})
    assert "mismatch" in reject_profile({"max_build_duration_s": 7201})
    assert "mismatch" in reject_profile({"max_diff_rows": LARGE_DIFF_IMAGE_LIMIT})
    assert "mismatch" in reject_profile({"cutover_rows_threshold": 10_001})
    assert "mismatch" in reject_profile({"cutover_lock_wait_ms": 26})
    assert "mismatch" in reject_profile({"cutover_deadline_ms": 10_001})
    assert "mismatch" in reject_profile({"disk_headroom_factor": 2.4})
    assert "mismatch" in reject_profile({"default_strategy": "shadow_required"})
    assert "mismatch" in reject_profile({"unexpected_setting": 1})
    assert "sources mismatch" in reject_profile(profile_sources={**expected_sources, "max_pin_buffer_bytes": "session"})
    for invalid in (
        None,
        {},
        {**observed_profile(), "profile": {**QUALIFICATION_PROFILE, "max_pin_buffer_bytes": None}},
        {**observed_profile(), "profile": {**QUALIFICATION_PROFILE, "max_pin_buffer_bytes": 17_179_869_184.0}},
        {**observed_profile(), "pin_buffer_setting_text": ""},
        {**observed_profile(), "profile_sources": {"max_pin_buffer_bytes": "command line"}},
    ):
        try:
            validate_qualification_profile(invalid)
        except RunError:
            pass
        else:
            raise AssertionError(f"unverifiable qualification profile was accepted: {invalid}")

    for rows in ROWS:
        assert rows in ROWS
    assert len(columns()) == 61
    assert full_scale_run_authorized(ROWS[0], None, None)
    assert not full_scale_run_authorized(ROWS[-1], "attempt-1", None)
    assert not full_scale_run_authorized(ROWS[-1], "attempt-1", "attempt-2")
    assert full_scale_run_authorized(ROWS[-1], "attempt-1", "attempt-1")
    assert initial_disk_reserve_bytes(ROWS[-1]) == math.ceil(11_000_000_000 * 1.15 * 2.5)
    assert initial_disk_reserve_bytes(ROWS[0]) < initial_disk_reserve_bytes(ROWS[-1])
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir)
        disk_samples = temp_path / "disk-samples.jsonl"
        monitor = temp_path / "headroom-monitor.json"
        initial_reserve = initial_disk_reserve_bytes(ROWS[-1])
        write_headroom_monitor(monitor, initial_reserve, initial_reserve,
                               initial_reserve + DISK_SOFT_STOP_BUFFER_BYTES)
        monitor_settings = json.loads(monitor.read_text(encoding="utf-8"))
        monitor_reserve = monitor_settings["minimum_free_bytes"]
        assert monitor_reserve == initial_disk_reserve_bytes(ROWS[-1])
        assert monitor_settings["protected_reserve_bytes"] == 31_625_000_000
        assert monitor_settings["soft_stop_free_bytes"] == 131_625_000_000
        sample_start = utc_now()
        disk_samples.write_text(json.dumps({"sampled_at": sample_start}) + "\n", encoding="utf-8")
        assert disk_samples_between(disk_samples, sample_start, sample_start) == 1
        disk_samples.unlink()
        sampler = HostDiskSampler(temp_path, disk_samples)
        try:
            initial_sample = json.loads(disk_samples.read_text(encoding="utf-8").splitlines()[0])
            assert initial_sample["free_bytes"] > 0 and initial_sample["total_bytes"] >= initial_sample["free_bytes"]
        finally:
            sampler.close()
    assert len(make_silver_query("ffsrc").split("UNION ALL")) == 2
    assert len(select_expressions("a").split(",\n       ")) == 61
    assert "sum(" in make_gold_query("silver") and "count(*)" in make_gold_query("silver")
    test_data_dir = Path(tempfile.gettempdir()) / f"pgtrickle-ffavail-data-selfcheck-{uuid.uuid4().hex}"
    created_data_dir = create_host_data_dir(test_data_dir)
    assert created_data_dir == test_data_dir.resolve() and created_data_dir.is_dir()
    shutil.rmtree(created_data_dir)
    try:
        create_host_data_dir(Path(tempfile.gettempdir()) / "unsafe-pgtrickle-data")
    except RunError:
        pass
    else:
        raise AssertionError("unsafe host data directory was accepted")
    assert not non_differential_refreshes([
        {"pgt_name": "umsatzstatistik", "action": "DIFFERENTIAL", "status": "COMPLETED"},
        {"pgt_name": "umsatz_kunde_monat", "action": "NO_DATA", "status": "COMPLETED"},
    ])
    assert non_differential_refreshes([
        {"pgt_name": "umsatz_kunde_monat", "action": "FULL", "status": "COMPLETED"},
    ]) == [{"pgt_name": "umsatz_kunde_monat", "action": "FULL", "status": "COMPLETED"}]
    assert "nextval('ffsrc_1.write_seq')" in select_expressions("", generated=True, source_schema="ffsrc_1")
    frontier_cte = frontier_source_cte("a", "ffsrc_1", "erp_sales_a", "0123456789abcdef", "0/10")
    assert "DISTINCT ON (c.satz_id)" in frontier_cte
    assert "ORDER BY c.satz_id, c.lsn, c.change_id" in frontier_cte
    assert "first_event.action = 'D'" in frontier_cte and "c.lsn > '0/10'::pg_lsn" in frontier_cte
    with patch(f"{__name__}.psql_command", return_value="0") as oracle_probe:
        probe_result = verify_frontier_source_reconstruction("127.0.0.1", 5432)
    probe_sql = oracle_probe.call_args.args[2]
    assert probe_result["passed"] and probe_result["compared_columns"] == 61
    assert probe_sql.count("EXCEPT ALL") == 2
    assert "'0/10'::pg_lsn" in probe_sql and "'0/20'::pg_lsn" in probe_sql
    assert "'before_delete6'" in probe_sql and "'latest5'" in probe_sql
    exact_compare = exact_diff_count_sql("actual_rows", "reference_rows", ["__pgt_row_id", "value"])
    assert 'FULL OUTER JOIN reference_rows reference' in exact_compare
    assert 'actual."__pgt_row_id" = reference."__pgt_row_id"' in exact_compare
    assert 'ROW(actual."value") IS DISTINCT FROM ROW(reference."value")' in exact_compare
    assert "EXCEPT ALL" not in exact_compare
    user_compare = exact_diff_count_sql("actual_rows", "reference_rows", ["value"])
    assert 'actual."__pgt_row_id" IS NOT NULL AND reference."__pgt_row_id" IS NOT NULL' in user_compare
    assert 'WHERE actual."__pgt_row_id" IS NULL' not in user_compare
    special_compare = exact_diff_count_sql(
        "actual_rows", "reference_rows", ["__pgt_aux_special_1"], normalize_special=True)
    assert "jsonb_build_object" in special_compare and "::numeric" in special_compare
    freshness_setup = initialize_sql(1, 1000, "2026-01-01 00:00:00+00")
    assert "refresh_mode => 'DIFFERENTIAL'" in freshness_setup
    assert "refresh_mode => 'FULL'" not in freshness_setup
    assert "UPDATE ffsrc_1.erp_sales_a SET ingested_at = clock_timestamp() WHERE satz_id = 920" in freshness_setup
    assert "UPDATE ffsrc_1.erp_sales_b SET ingested_at = clock_timestamp() WHERE satz_id = 1000" in freshness_setup
    assert freshness_setup.count("schedule => '7d'") == 2
    assert bounded_source_stage_counts([
        {"pgt_name": "umsatz_kunde_monat", "action": "DIFFERENTIAL", "status": "COMPLETED",
         "refresh_reason_detail": json.dumps({"bounded_sources_staged": 0})}
        for _ in range(5)
    ], "umsatz_kunde_monat") == [0] * 5
    assert bounded_source_stage_counts([
        {"pgt_name": "umsatz_kunde_monat", "action": "DIFFERENTIAL", "status": "COMPLETED",
         "refresh_reason_detail": "not-json"}
    ], "umsatz_kunde_monat") == [None]
    metric_sql = create_metric_functions(1)
    assert "sum(pg_column_size" not in metric_sql and "count(*) FROM %s c" not in metric_sql
    assert "FROM pg_stat_activity" in metric_sql and "data_timestamp INTO silver_max" in metric_sql
    assert "FROM pg_stat_all_tables" in metric_sql
    with tempfile.TemporaryDirectory() as temp_dir:
        artifact_dir = Path(temp_dir)
        sample = artifact_dir / "lock-samples.tsv"
        sample.write_bytes(b"sample\n")
        pgbench_dir = artifact_dir / "pgbench"
        pgbench_dir.mkdir()
        pgbench_sample = pgbench_dir / "reader.123"
        pgbench_sample.write_bytes(b"sample\n")
        compress_raw_artifacts(artifact_dir)
        assert gzip.decompress((artifact_dir / "lock-samples.tsv.gz").read_bytes()) == b"sample\n"
        assert gzip.decompress((pgbench_dir / "reader.123.gz").read_bytes()) == b"sample\n"
    with tempfile.TemporaryDirectory() as temp_dir:
        pgbench_dir = Path(temp_dir) / "pgbench"
        pgbench_dir.mkdir()
        (pgbench_dir / "reader.stdout.log").write_text("client 0 aborted in command 1: ERROR: stale read\n", encoding="utf-8")
        assert pgbench_sql_errors(Path(temp_dir)) == [
            {"log": "reader.stdout.log", "message": "client 0 aborted in command 1: ERROR: stale read"}
        ]
    sample = parse_pgbench_log_line("0 199 2241 0 1175850568 995598")
    assert sample == (1175850568 * 1_000_000 + 995598 - 2241, 2.241)
    plan_log = b'''2026-01-01 00:00:00.000 UTC [1] LOG: duration: 1 ms plan:
{ "Query Text": "INSERT INTO \\"silver_7\\".\\"__pgt_shadow_42_1\\" SELECT value", "Plan": {"Actual Total Time": 1, "Shared Hit Blocks": 1} }
2026-01-01 00:00:00.001 UTC [2] app=ffavail-locked-full db=postgres user=postgres LOG: duration: 2 ms plan:
{ "Query Text": "SELECT pgtrickle.refresh_stream_table('silver')", "Plan": {"Actual Total Time": 2, "Shared Read Blocks": 1} }
2026-01-01 00:00:00.001 UTC [2] app=ffavail-locked-full db=postgres user=postgres LOG: duration: 3 ms plan:
{ "Query Text": "INSERT INTO \\"silver_7\\".\\"umsatzstatistik\\" SELECT value", "Plan": {"Actual Total Time": 3, "Shared Read Blocks": 1} }
2026-01-01 00:00:00.002 UTC [3] app=pg_trickle db=postgres user=postgres LOG: duration: 2 ms plan:
{ "Query Text": "CREATE TEMP TABLE pg_temp.\\"__pgt_cdc_42_99\\" ON COMMIT DROP AS SELECT * FROM pgtrickle_changes.changes_99", "Plan": {"Actual Total Time": 2, "Shared Hit Blocks": 1} }
2026-01-01 00:00:00.002 UTC [3] app=pg_trickle db=postgres user=postgres LOG: duration: 3 ms plan:
{ "Query Text": "INSERT INTO pg_temp.\\"__pgt_delta_42\\" SELECT * FROM pgtrickle._bounded_stage_scan(42::bigint, 99::oid, '0/40'::pg_lsn, 0::smallint)", "Plan": {"Actual Total Time": 3, "Shared Hit Blocks": 1} }
2026-01-01 00:00:00.003 UTC [4] app=pg_trickle db=postgres user=postgres LOG: duration: 4 ms plan:
{ "Query Text": "MERGE INTO \\"gold_7\\".\\"umsatz_kunde_monat\\" AS st USING delta", "Plan": {"Actual Total Time": 4, "Shared Hit Blocks": 1} }
2026-01-01 00:00:00.004 UTC [5] app=pg_trickle db=postgres user=postgres LOG: duration: 5 ms plan:
{ "Query Text": "MERGE INTO \\"silver_7\\".\\"__pgt_shadow_42_1\\" AS st USING delta", "Plan": {"Actual Total Time": 5, "Shared Hit Blocks": 1} }
2026-01-01 00:00:00.005 UTC [6] app=pg_trickle db=postgres user=postgres LOG: duration: 6 ms plan:
{ "Query Text": "WITH old_rows AS (SELECT * FROM \\"silver_7\\".\\"umsatzstatistik\\") INSERT INTO \\"silver_7\\".\\"__pgt_shadow_diff_42_1\\" SELECT value", "Plan": {"Actual Total Time": 6, "Shared Hit Blocks": 1} }
2026-01-01 00:00:00.006 UTC [7] app=pg_trickle db=postgres user=postgres LOG: duration: 7 ms plan:
{ "Query Text": "INSERT INTO pg_temp.\\"__pgt_delta_43\\" SELECT value", "Plan": {"Actual Total Time": 7, "Shared Hit Blocks": 1} }
'''
    plan_evidence = plan_witnesses(
        plan_log, silver_schema="silver_7", silver_pgt_id=42,
        gold_schema="gold_7", gold_pgt_id=43,
        shadow_build=True,
    )
    assert plan_evidence["actual_analyze_buffer_plan_records"]["bulk_build"] == 1
    assert plan_evidence["actual_analyze_buffer_plan_records"]["catch_up"] == 3
    assert plan_evidence["actual_analyze_buffer_plan_records"]["downstream_diff_staging"] == 1
    assert plan_evidence["actual_analyze_buffer_plan_records"]["locked_full_refresh"] == 1
    assert plan_evidence["actual_analyze_buffer_plan_records"]["silver_differential_refresh"] == 1
    assert plan_evidence["actual_analyze_buffer_plan_records"]["gold_differential_refresh"] == 2
    assert plan_evidence["catchup_plan_details"]["delta_evaluation_and_materialization"][0]["execution_time_ms"] == 3
    assert len(plan_evidence["catchup_plan_details"]["shadow_application"]) == 1
    assert len(plan_evidence["catchup_plan_details"]["cdc_staging"]) == 1
    assert len(plan_evidence["catchup_plan_details"]["bounded_source_dvm_plans"]) == 1
    assert plan_evidence["bounded_source_dvm_plan_records"] == 1
    import csv
    with tempfile.TemporaryDirectory() as temporary:
        sample_path = Path(temporary) / "lock-samples.tsv"
        fields = ["run_id", "sampled_at", "application_name", "pid", "backend_type",
                  "wait_event_type", "wait_event", "locktype", "relation_name", "mode",
                  "granted", "blockers", "blocker_processes", "shadow_phase"]
        rows = [
            {"run_id": 1, "sampled_at": "2026-01-01T00:00:00+00:00", "application_name": "ffavail-writer",
             "pid": 7, "backend_type": "client backend", "wait_event_type": "Lock", "wait_event": "extend",
             "locktype": "extend", "relation_name": "public.erp_sales_a", "mode": "RowExclusiveLock",
             "granted": "f", "blockers": "{10}", "blocker_processes": json.dumps([
                 {"pid": 10, "application_name": "pg_trickle", "backend_type": "background worker",
                  "shadow_build_id": 12, "shadow_phase": "STAGING_DIFF"}]), "shadow_phase": "STAGING_DIFF"},
            {"run_id": 1, "sampled_at": "2026-01-01T00:00:00.100000+00:00", "application_name": "ffavail-writer",
             "pid": 8, "backend_type": "client backend", "wait_event_type": "Lock", "wait_event": "extend",
             "locktype": "extend", "relation_name": "public.erp_sales_a", "mode": "RowExclusiveLock",
             "granted": "f", "blockers": "{10,11}", "blocker_processes": json.dumps([
                 {"pid": 10, "application_name": "pg_trickle", "backend_type": "background worker",
                  "shadow_build_id": 12, "shadow_phase": "STAGING_DIFF"},
                 {"pid": 11, "application_name": "ffavail-other-writer", "backend_type": "client backend"}]),
             "shadow_phase": "STAGING_DIFF"},
            {"run_id": 1, "sampled_at": "2026-01-01T00:00:00.200000+00:00", "application_name": "ffavail-writer",
             "pid": 9, "backend_type": "client backend", "wait_event_type": "Lock", "wait_event": "relation",
             "locktype": "relation", "relation_name": "public.erp_sales_a", "mode": "RowExclusiveLock",
             "granted": "f", "blockers": "{13}", "blocker_processes": json.dumps([
                 {"pid": 13, "application_name": "ffavail-writer", "backend_type": "client backend"}]),
             "shadow_phase": "STAGING_DIFF"},
        ]
        with sample_path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=fields, delimiter="\t")
            writer.writeheader()
            writer.writerows(rows)
        sampled_locks = lock_wait_stats(sample_path)
        causes = sampled_locks["diagnostic_classification"]["causality"]
        assert causes["refresh_strategy_attributable"]["sample_rows"] == 1
        assert causes["shadow_induced_candidate"]["sample_rows"] == 1
        assert causes["writer_to_writer"]["sample_rows"] == 1
        assert sampled_locks["diagnostic_classification"]["lock_kind"]["relation_extension"]["sample_rows"] == 2
        assert sampled_locks["diagnostic_classification"]["lock_kind"]["relation_level"]["sample_rows"] == 1
        assert {item["pid"] for item in sampled_locks["shadow_worker_pid_samples"]} == {"10"}
    wait_log = b'''2026-01-01 00:00:00.000 UTC [7] app=ffavail-reader-silver db=postgres user=postgres LOG: process 7 still waiting for AccessShareLock on relation 42 after 50.6 ms
2026-01-01 00:00:00.001 UTC [7] app=ffavail-reader-silver db=postgres user=postgres LOG: process 7 acquired AccessShareLock on relation 42 after 55.2 ms
'''
    parsed_wait_logs = lock_wait_log_stats(
        wait_log + wait_log.replace(b"ffavail-reader-silver", b"FFAVAIL-READER-SILVER")
    )
    assert parsed_wait_logs["waits"]["silver_reader"] == {"events": 4, "max_logged_wait_ms": 55.2}
    source_wait = lock_wait_log_stats(
        b"2026-01-01 00:00:00.000 UTC [7] app=ffavail-writer db=postgres user=postgres "
        b"LOG: process 7 still waiting for ExclusiveLock on extension of relation 17913 of database 5 after 88.294 ms\n"
        b"2026-01-01 00:00:00.000 UTC [7] app=ffavail-writer db=postgres user=postgres "
        b"DETAIL: Process holding the lock: 8. Lock wait queue: 7.\n"
        b"2026-01-01 00:00:00.000 UTC [8] app=ffavail-writer db=postgres user=postgres LOG: writer transaction\n"
    )
    assert source_wait["events"][0]["lock_kind"] == "relation_extension"
    assert source_wait["events"][0]["blocker_pid"] == "8"
    assert source_wait["events"][0]["causality"] == "writer_to_writer"
    with tempfile.TemporaryDirectory() as temporary:
        status_path = Path(temporary) / "build-status.jsonl"
        status_path.write_text(json.dumps({
            "sampled_at": "2026-01-01T00:00:00+00:00", "state": "SNAPSHOT_FENCING",
        }) + "\n", encoding="utf-8")
        fenced_wait = lock_wait_log_stats(
            b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
            b"LOG: process 9 still waiting for ShareLock on transaction 42 after 50.1 ms\n"
            b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
            b"DETAIL: Process holding the lock: 10. Lock wait queue: 9.\n"
            b"2026-01-01 00:00:00.000 UTC [10] app=pg_trickle db=postgres user=postgres LOG: worker\n",
            status_path,
        )
        assert fenced_wait["events"][0]["lock_kind"] == "snapshot_fencing_candidate"
        assert fenced_wait["events"][0]["phase"] == "SNAPSHOT_FENCING"
        assert fenced_wait["events"][0]["causality"] == "shadow_induced_candidate"
        worker_samples = [{
            "sampled_at": "2026-01-01T00:00:00+00:00", "pid": "10",
            "build_id": 12, "phase": "SNAPSHOT_FENCING",
        }]
        attributed_wait = lock_wait_log_stats(
            b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
            b"LOG: process 9 still waiting for ShareLock on transaction 42 after 50.1 ms\n"
            b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
            b"DETAIL: Process holding the lock: 10. Lock wait queue: 9.\n"
            b"2026-01-01 00:00:00.080 UTC [9] app=ffavail-writer db=postgres user=postgres "
            b"LOG: process 9 acquired ShareLock on transaction 42 after 80.0 ms\n"
            b"2026-01-01 00:00:00.000 UTC [10] app=pg_trickle db=postgres user=postgres LOG: worker\n",
            status_path, worker_samples,
        )
        assert attributed_wait["events"][0]["causality"] == "refresh_strategy_attributable"
        assert attributed_wait["events"][0]["completed_wait_ms"] == 80.0
        assert attributed_wait["events"][0]["shadow_build_id"] == 12
        mixed_wait = lock_wait_log_stats(
            b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
            b"LOG: process 9 still waiting for ShareLock on transaction 42 after 50.1 ms\n"
            b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
            b"DETAIL: Process holding the lock: 10, 11. Lock wait queue: 9.\n"
            b"2026-01-01 00:00:00.000 UTC [10] app=pg_trickle db=postgres user=postgres LOG: worker\n"
            b"2026-01-01 00:00:00.000 UTC [11] app=ffavail-writer db=postgres user=postgres LOG: writer\n",
            status_path, worker_samples,
        )
        assert mixed_wait["events"][0]["blocker_pids"] == ["10", "11"]
        assert mixed_wait["events"][0]["causality"] == "shadow_induced_candidate"
    no_wait_lock_metrics = {
        "sampler_samples": 20,
        "source_writer_wait_ms": distribution([]),
        "silver_reader_wait_ms": distribution([]),
        "diagnostic_classification": {"causality": {}},
    }
    no_wait_logs = lock_wait_log_stats(b"")
    other_progress = {"completed_refreshes_during_full": 3}
    sampled_freshness = {
        "silver_staleness_ms": {"samples": 20},
        "gold_refresh_age_ms": {"samples": 20},
    }
    workload = {
        "source_writer_transactions": 100,
        "silver_reader_transactions": 50,
        "gold_reader_transactions": 50,
    }
    assert availability_acceptance(
        25_000_000, "shadow", no_wait_lock_metrics, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )["passed"]
    writer_waits = dict(no_wait_lock_metrics)
    writer_waits["source_writer_wait_ms"] = distribution([10])
    assert availability_acceptance(
        25_000_000, "shadow", writer_waits, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )["status"] == "INCONCLUSIVE"
    ordinary_waits = dict(no_wait_lock_metrics)
    ordinary_waits.update({
        "source_writer_wait_ms": distribution([68.6]),
        "source_writer_wait_by_causality": {
            "writer_to_writer": {"phases": {"STAGING_DIFF": distribution([68.6])}}
        },
        "diagnostic_classification": {"causality": {
            "writer_to_writer": {"sample_rows": 1, "phases": ["STAGING_DIFF"]},
            "refresh_strategy_attributable": {"sample_rows": 0, "phases": []},
            "shadow_induced_candidate": {"sample_rows": 0, "phases": []},
            "unattributed_writer_wait": {"sample_rows": 0, "phases": []},
        }},
    })
    ordinary_result = availability_acceptance(
        25_000_000, "shadow", ordinary_waits, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )
    assert ordinary_result["status"] == "PASS"
    assert ordinary_result["source_writer_contention"]["writer_to_writer_sample_rows"] == 1
    phase_one_wait = dict(no_wait_lock_metrics)
    phase_one_wait.update({
        "source_writer_wait_ms": distribution([80]),
        "source_writer_wait_by_causality": {
            "refresh_strategy_attributable": {"phases": {"SNAPSHOT_FENCING": distribution([80])}}
        },
        "diagnostic_classification": {"causality": {
            "writer_to_writer": {"sample_rows": 0},
            "refresh_strategy_attributable": {"sample_rows": 1},
            "shadow_induced_candidate": {"sample_rows": 0},
            "unattributed_writer_wait": {"sample_rows": 0},
        }},
    })
    assert availability_acceptance(
        25_000_000, "shadow", phase_one_wait, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )["status"] == "PASS"
    phase_one_at_limit = json.loads(json.dumps(phase_one_wait))
    phase_one_at_limit["source_writer_wait_by_causality"]["refresh_strategy_attributable"]["phases"] = {
        "SNAPSHOT_FENCING": distribution([100])
    }
    assert availability_acceptance(
        25_000_000, "shadow", phase_one_at_limit, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )["status"] == "FAIL"
    phase_two_wait = json.loads(json.dumps(phase_one_wait))
    phase_two_wait["source_writer_wait_by_causality"]["refresh_strategy_attributable"]["phases"] = {
        "BUILDING": distribution([10])
    }
    assert availability_acceptance(
        25_000_000, "shadow", phase_two_wait, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )["status"] == "FAIL"
    assert availability_acceptance(
        25_000_000, "shadow", no_wait_lock_metrics, fenced_wait,
        other_progress, sampled_freshness, workload, [],
    )["status"] == "INCONCLUSIVE"
    incomplete_phase_one = lock_wait_log_stats(
        b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
        b"LOG: process 9 still waiting for ShareLock on transaction 42 after 50.1 ms\n"
        b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
        b"DETAIL: Process holding the lock: 10. Lock wait queue: 9.\n",
        status_path, worker_samples,
    )
    assert availability_acceptance(
        25_000_000, "shadow", no_wait_lock_metrics, incomplete_phase_one,
        other_progress, sampled_freshness, workload, [],
    )["status"] == "INCONCLUSIVE"
    cutover_worker_samples = [{
        "sampled_at": "2026-01-01T00:00:00+00:00", "pid": "10",
        "build_id": 12, "phase": "CUTOVER",
    }]
    cutover_wait = lock_wait_log_stats(
        b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
        b"LOG: process 9 still waiting for ShareLock on relation 42 after 50.1 ms\n"
        b"2026-01-01 00:00:00.000 UTC [9] app=ffavail-writer db=postgres user=postgres "
        b"DETAIL: Process holding the lock: 10. Lock wait queue: 9.\n"
        b"2026-01-01 00:00:00.000 UTC [10] app=pg_trickle db=postgres user=postgres LOG: worker\n",
        status_path, cutover_worker_samples,
    )
    assert availability_acceptance(
        25_000_000, "shadow", no_wait_lock_metrics, cutover_wait,
        other_progress, sampled_freshness, workload, [],
    )["status"] == "FAIL"
    reader_waits = dict(no_wait_lock_metrics)
    reader_waits["silver_reader_wait_ms"] = distribution([50])
    assert not availability_acceptance(
        25_000_000, "shadow", reader_waits, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )["passed"]
    assert availability_acceptance(
        100_000, "shadow", {}, {}, {}, {}, {}, [],
    )["assessed"] is False
    locked_wait_metrics = {
        "sampler_samples": 20,
        "source_writer_wait_ms": distribution([100]),
        "silver_reader_wait_ms": distribution([100]),
    }
    assert availability_acceptance(
        25_000_000, "locked", locked_wait_metrics, no_wait_logs,
        other_progress, sampled_freshness, workload, [],
    )["passed"]
    with tempfile.TemporaryDirectory() as temp_dir:
        history_path = Path(temp_dir) / "refresh-history.json"
        window_start = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        window_end = window_start + dt.timedelta(seconds=3)
        def history_row(second: int, duration_ms: float) -> dict[str, Any]:
            end_time = window_start + dt.timedelta(seconds=second)
            return {
                "pgt_schema": "other_9", "pgt_name": "other_st",
                "history": {
                    "status": "COMPLETED",
                    "end_time": end_time.isoformat(),
                    "duration_ms": duration_ms,
                },
            }
        history_path.write_text(json.dumps([history_row(1, 12), history_row(2, 20)]), encoding="utf-8")
        stream_metrics = unrelated_stream_metrics(history_path, 9, {
            "started_epoch_us": int(window_start.timestamp() * 1_000_000),
            "finished_epoch_us": int(window_end.timestamp() * 1_000_000),
        })
        assert stream_metrics["completed_refreshes_during_full"] == 2
        assert stream_metrics["max_refresh_duration_during_full_ms"] == 20
        assert stream_metrics["max_completion_gap_during_full_ms"] == 1000
    telemetry = parse_shadow_catchup_events(b'''2026-01-01 00:00:00 UTC [9] LOG: [pg_trickle] SHADOW_CATCHUP_START build_id=7 generation=1 baseline_frontier_ts=1767225600Z max_rounds=20 max_no_progress_rounds=3 max_build_duration_s=7200 max_pin_buffer_bytes=17179869184 cutover_rows_threshold=10000
2026-01-01 00:00:01 UTC [9] LOG: [pg_trickle] SHADOW_CATCHUP_ROUND build_id=7 generation=1 round=1 progress_rounds=1 outcome=progressed round_ms=100 frontier_before={"sources":{"42":{"lsn":"0/10"}},"data_timestamp":"t0"} frontier_after={"sources":{"42":{"lsn":"0/20"}},"data_timestamp":"t1"} fenced_bound=0/20 cdc_input_rows_estimate=100 delta_materialized_rows=80 applied_delta_rows=75 pending_probe_sampled=true pending_cdc_rows_capped=10001 pending_saturated=true heldback_rounds=0 pinned_buffer_bytes=1000 pin_budget_bytes=17179869184 duration_budget_s=7200 duration_remaining_s=7000 rounds_remaining=19 cdc_staging_ms=10 dvm_generation_ms=1 bounded_source_ms=0 delta_materialization_ms=50 shadow_apply_ms=20
2026-01-01 00:00:01.050 UTC [9] LOG: [pg_trickle] SHADOW_CATCHUP_ROUND build_id=7 generation=1 round=2 progress_rounds=1 outcome=held_back round_ms=50 frontier_before={"sources":{"42":{"lsn":"0/20"}},"data_timestamp":"t1"} frontier_after={"sources":{"42":{"lsn":"0/20"}},"data_timestamp":"t1"} fenced_bound=0/20 cdc_input_rows_estimate=0 delta_materialized_rows=0 applied_delta_rows=0 pending_probe_sampled=false pending_cdc_rows_capped=-1 pending_saturated=false heldback_rounds=1 pinned_buffer_bytes=1000 pin_budget_bytes=17179869184 duration_budget_s=7200 duration_remaining_s=6999 rounds_remaining=19 cdc_staging_ms=0 dvm_generation_ms=0 bounded_source_ms=0 delta_materialization_ms=0 shadow_apply_ms=0
2026-01-01 00:00:02 UTC [9] LOG: [pg_trickle] SHADOW_CATCHUP_ABORT build_id=7 generation=1 reason_code=SHADOW_BUILD_TIMEOUT elapsed_s=7201 duration_remaining_s=-1 pinned_buffer_bytes=2000 pin_budget_remaining_bytes=17179867184 rounds_remaining=18 no_progress_rounds=0 no_progress_rounds_remaining=3 cdc_input_rows_estimate=100 delta_materialized_rows=80 applied_delta_rows=75 cdc_staging_ms=10 dvm_generation_ms=1 bounded_source_ms=0 delta_materialization_ms=50 shadow_apply_ms=20
''')
    assert telemetry["worker_configuration_verified"]
    assert telemetry["worker_configuration"]["max_rounds"] == 20
    assert telemetry["worker_configuration"]["max_pin_buffer_bytes"] == PIN_BUFFER_LIMIT_BYTES
    bad_worker_limit = parse_shadow_catchup_events(
        b'''2026-01-01 00:00:00 UTC [9] LOG: [pg_trickle] SHADOW_CATCHUP_START build_id=7 generation=1 baseline_frontier_ts=1767225600Z max_rounds=20 max_no_progress_rounds=3 max_build_duration_s=7200 max_pin_buffer_bytes=17179869185 cutover_rows_threshold=10000'''
    )
    assert not bad_worker_limit["worker_configuration_verified"]
    bad_worker_rounds = parse_shadow_catchup_events(
        b'''2026-01-01 00:00:00 UTC [9] LOG: [pg_trickle] SHADOW_CATCHUP_START build_id=7 generation=1 baseline_frontier_ts=1767225600Z max_rounds=21 max_no_progress_rounds=3 max_build_duration_s=7200 max_pin_buffer_bytes=17179869184 cutover_rows_threshold=10000'''
    )
    assert not bad_worker_rounds["worker_configuration_verified"]
    assert telemetry["rounds"][0]["applied_delta_rows"] == 75
    assert telemetry["rounds"][0]["shadow_apply_sql_rows_per_second"] == 3_750
    assert telemetry["rounds"][0]["round_wall_applied_rows_per_second"] == 750
    assert "applied_rows_per_second" not in telemetry["rounds"][0]
    assert telemetry["rounds"][0]["frontier_before"] == '{"sources":{"42":{"lsn":"0/10"}},"data_timestamp":"t0"}'
    assert telemetry["rounds"][0]["frontier_after"] == '{"sources":{"42":{"lsn":"0/20"}},"data_timestamp":"t1"}'
    assert telemetry["rounds"][0]["pending_cdc_rows_capped"] == 10001
    assert telemetry["rounds"][0]["pending_saturated"] is True
    assert telemetry["rounds"][0]["pending_probe_sampled"] is True
    assert telemetry["rounds"][1]["outcome"] == "held_back"
    assert telemetry["rounds"][1]["frontier_before"] == telemetry["rounds"][1]["frontier_after"]
    assert telemetry["rounds"][1]["pending_probe_sampled"] is False
    assert telemetry["rounds"][1]["pending_cdc_rows_capped"] == -1
    assert telemetry["rounds"][1]["pending_saturated"] is False
    assert telemetry["pending_probe_telemetry_complete"] is True
    assert telemetry["abort_events"][0]["reason_code"] == "SHADOW_BUILD_TIMEOUT"
    assert telemetry["abort_events"][0]["duration_remaining_s"] == -1
    assert telemetry["abort_events"][0]["pin_budget_remaining_bytes"] == 17_179_867_184
    assert telemetry["abort_events"][0]["no_progress_rounds_remaining"] == 3
    assert peak_catchup_pin_bytes(telemetry) == 2_000
    round_metrics = telemetry["rounds"][0]
    add_writer_rate_metrics(telemetry, [
        (round_metrics["round_started_epoch_us"] + 20_000, 20),
        (round_metrics["round_finished_epoch_us"] + 1_000, 10),
    ], "insert", 1000, 1000)
    assert round_metrics["writer_transactions_committed_during_round"] == 1
    assert round_metrics["incoming_cdc_rows_per_second_estimate"] == 10_000
    assert round_metrics["round_wall_cdc_input_rows_per_second_estimate"] == 1_000
    assert "effective_catchup_input_rows_per_second_estimate" not in round_metrics
    assert round_metrics["cdc_window_ms"] == 900
    assert round(round_metrics["cdc_arrival_rows_per_second_estimate"], 3) == 111.111
    assert "not an exact backlog count" in telemetry["pending_probe_semantics"]
    assert "held_back rounds" in telemetry["pending_probe_semantics"]
    mixed_telemetry = {"baseline_frontier_epoch_us": None, "rounds": [{
        "round_started_epoch_us": 1_000_000, "round_finished_epoch_us": 2_000_000,
        "outcome": "progressed", "cdc_input_rows_estimate": 0,
    }]}
    add_writer_rate_metrics(mixed_telemetry, [], "mixed", 1000, 1000)
    assert mixed_telemetry["rounds"][0]["nominal_cdc_rows_per_writer_transaction"] == 1003
    writer_log = b'''2026-01-01 00:00:00.000 UTC [7] app=ffavail-writer db=postgres user=postgres LOG: duration: 4 ms statement: INSERT INTO ffsrc_1.erp_sales_a VALUES (1)
2026-01-01 00:00:00.002 UTC [7] app=ffavail-writer db=postgres user=postgres LOG: duration: 2 ms statement: UPDATE ffsrc_1.erp_sales_a SET stat_menge=1
2026-01-01 00:00:00.003 UTC [7] app=ffavail-writer db=postgres user=postgres LOG: duration: 1 ms statement: DELETE FROM ffsrc_1.erp_sales_a WHERE satz_id=1
2026-01-01 00:00:00.005 UTC [7] app=ffavail-writer db=postgres user=postgres LOG: duration: 1 ms statement: COMMIT
'''
    writer_samples = server_writer_samples(writer_log, "writer")
    assert len(writer_samples) == 1 and writer_samples[0][1] == 8.0
    assert len(server_writer_samples(writer_log.split(b"statement: COMMIT")[0], "writer")) == 1
    assert percentile([0, 10], 0.5) == 5


def run_preflight_only(
    image: str,
    allow_memory_shortfall_once: bool = False,
    max_diff_rows: int = DEFAULT_DIFF_IMAGE_LIMIT,
    large_diff_profile: bool = False,
) -> int:
    for executable in ("docker", "psql", "pg_isready", "pgrep"):
        if shutil.which(executable) is None:
            raise RunError(f"required preflight executable not found: {executable}")
    active_containers = command(["docker", "ps", "-q"]).stdout.strip()
    if active_containers:
        raise RunError("active Docker containers found; preflight will not compete with other workloads")
    local_postgres = command(["pgrep", "-x", "postgres"], check=False)
    if local_postgres.returncode == 0 and local_postgres.stdout.strip():
        raise RunError("a host PostgreSQL process is active; preflight will not compete with it")

    container = f"ffavail-profile-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    host, port = "127.0.0.1", 0
    container_started = False
    report: dict[str, Any] = {}
    cleanup_errors: list[str] = []
    with tempfile.TemporaryDirectory(prefix="pgtrickle-ffavail-preflight-") as temp_dir:
        data_dir = Path(temp_dir)
        pg_data = data_dir / "pg"
        pg_data.mkdir()
        password = new_database_password()
        startup_settings = qualification_startup_settings(max_diff_rows)
        required_disk = initial_disk_reserve_bytes(ROWS[-1])
        if large_diff_profile:
            required_disk = max(required_disk, LARGE_DIFF_MIN_INITIAL_FREE_BYTES)
        available_disk = shutil.disk_usage(data_dir).free
        if available_disk < required_disk:
            raise RunError(
                f"insufficient disk headroom for qualification preflight: need {required_disk} bytes, "
                f"have {available_disk}"
            )
        image_id = command(["docker", "image", "inspect", image, "--format", "{{.Id}}"])
        if is_immutable_image_id(image) and image_id.stdout.strip() != image:
            raise RunError("preflight image ID did not resolve to the same immutable local image")
        if command(["docker", "ps", "-aq", "--filter", f"name=^/{container}$"]).stdout.strip():
            raise RunError(f"preflight container name already exists: {container}")

        docker_args = [
            "docker", "run", "-d", "--name", container, "--shm-size=2g",
            f"--cpus={CONTAINER_CPUS}", f"--memory={CONTAINER_MEMORY_BYTES}",
            "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
            "-v", f"{pg_data}:/var/lib/postgresql", image, "postgres",
        ]
        for setting in startup_settings:
            docker_args.extend(["-c", setting])
        try:
            docker_env = os.environ.copy()
            docker_env["POSTGRES_PASSWORD"] = password
            command(docker_args, env=docker_env)
            container_started = True
            hardware = host_hardware(data_dir, image, container)
            inspect = hardware.get("container_inspect") or {}
            host_config = inspect.get("HostConfig") or {}
            if (host_config.get("NanoCpus") != CONTAINER_CPUS * 1_000_000_000
                    or host_config.get("Memory") != CONTAINER_MEMORY_BYTES
                    or host_config.get("ShmSize") != 2 * 1024**3):
                raise RunError(
                    f"Docker container limits differ from the qualification profile: "
                    f"NanoCpus={host_config.get('NanoCpus')} Memory={host_config.get('Memory')} "
                    f"ShmSize={host_config.get('ShmSize')}"
                )
            port_text = command(["docker", "port", container, "5432/tcp"]).stdout.strip()
            if not port_text:
                raise RunError("Docker did not publish the preflight PostgreSQL port")
            port_text = port_text.splitlines()[0]
            port = int(port_text.rsplit(":", 1)[1])
            wait_ready(host, port, 300)
            docker_mem_available = linux_mem_available_bytes(
                command(["docker", "exec", container, "cat", "/proc/meminfo"]).stdout
            )
            docker_vm_space = docker_vm_root_space(container)
            verify_exact_diff_comparator(host, port)
            frontier = verify_frontier_source_reconstruction(host, port)
            version_and_strategy = psql_command(
                host, port,
                "SELECT current_setting('server_version') || E'\\t' || current_setting('pg_trickle.full_refresh_strategy')",
            )
            version, default_strategy = version_and_strategy.split("\t", 1)
            if not version.startswith("18.7") or default_strategy != "locked":
                raise RunError(f"expected PostgreSQL 18.7 and default locked strategy, got {version}, {default_strategy}")
            profile, pin_display, sources = verify_qualification_profile(host, port, max_diff_rows)
            startup_profile = verify_qualification_startup_profile(host, port, startup_settings)
            wal_retention_profile = verify_wal_retention_profile(host, port)
            set_full_refresh_strategy(host, port, "shadow_required")
            shadow_strategy, effective_pin, effective_rounds = psql_command(
                host, port,
                "SELECT current_setting('pg_trickle.full_refresh_strategy') || E'\\t' || "
                "pgtrickle._shadow_max_pin_buffer_bytes() || E'\\t' || "
                "current_setting('pg_trickle.shadow_max_catchup_rounds')::integer",
            ).split("\t")
            if (shadow_strategy != "shadow_required" or int(effective_pin) != PIN_BUFFER_LIMIT_BYTES
                    or int(effective_rounds) != QUALIFICATION_PROFILE["max_catchup_rounds"]):
                raise RunError("shadow_required profile changed or became unverifiable after strategy selection")

            docker_memory = hardware.get("docker_mem_total")
            docker_cpus = hardware.get("docker_ncpu")
            blockers = []
            if not isinstance(docker_cpus, int) or docker_cpus < CONTAINER_CPUS:
                blockers.append(f"Docker exposes fewer than {CONTAINER_CPUS} CPUs")
            if not docker_memory_exceeds_cap(docker_memory):
                blockers.append(
                    f"Docker total memory {docker_memory} bytes does not exceed the "
                    f"{CONTAINER_MEMORY_BYTES}-byte container cap, leaving no Docker/PostgreSQL overhead"
                )
            if not docker_memory_exceeds_cap(docker_mem_available):
                blockers.append(
                    f"Docker VM MemAvailable {docker_mem_available} bytes after PostgreSQL startup does not exceed "
                    f"the {CONTAINER_MEMORY_BYTES}-byte container cap"
                )
            if large_diff_profile and (
                not isinstance(docker_memory, int)
                or docker_memory < LARGE_DIFF_MIN_DOCKER_MEMORY_BYTES
            ):
                blockers.append(
                    f"large-diff profile requires at least {LARGE_DIFF_MIN_DOCKER_MEMORY_BYTES} bytes "
                    f"of Docker VM memory; observed {docker_memory}"
                )
            if docker_vm_space["free_bytes"] < required_disk:
                blockers.append(
                    f"Docker VM root has {docker_vm_space['free_bytes']} free bytes, below the "
                    f"{required_disk}-byte disk requirement"
                )
            report = {
                "profile_verified": True,
                "postgres_version": version,
                "default_strategy": default_strategy,
                "shadow_strategy": shadow_strategy,
                "qualification_profile": profile,
                "large_diff_profile_opted_in": large_diff_profile,
                "pin_buffer_setting_text": pin_display,
                "effective_pin_buffer_bytes": PIN_BUFFER_LIMIT_BYTES,
                "qualification_profile_sources": sources,
                "postgres_startup_profile": startup_profile,
                "postgres_startup_profile_verified": True,
                "wal_retention_profile": wal_retention_profile,
                "effective_pin_bytes_after_shadow_strategy": int(effective_pin),
                "effective_round_limit_after_shadow_strategy": int(effective_rounds),
                "frontier_oracle_preflight": frontier,
                "container_resource_limits": {
                    "cpus": CONTAINER_CPUS,
                    "memory_bytes": host_config.get("Memory"),
                    "shared_memory_bytes": host_config.get("ShmSize"),
                },
                "docker_available_resources": {
                    "cpus": docker_cpus,
                    "memory_total_bytes": docker_memory,
                    "memory_available_bytes_at_preflight": docker_mem_available,
                },
                "disk_headroom": {
                    "available_bytes": available_disk,
                    "required_bytes": required_disk,
                    "sufficient": available_disk >= required_disk,
                    "host_total_bytes": shutil.disk_usage(data_dir).total,
                    "docker_vm_root_available_bytes": docker_vm_space["free_bytes"],
                    "docker_vm_root_total_bytes": docker_vm_space["total_bytes"],
                    "docker_vm_sufficient": docker_vm_space["free_bytes"] >= required_disk,
                    "docker_disk_image": hardware.get("docker_disk_image"),
                    "docker_storage_summary": hardware.get("docker_storage_summary"),
                },
                "large_diff_resource_minima": {
                    "docker_memory_total_bytes": LARGE_DIFF_MIN_DOCKER_MEMORY_BYTES,
                    "docker_mem_available_bytes_exclusive": LARGE_DIFF_MIN_MEM_AVAILABLE_BYTES,
                    "initial_free_bytes": LARGE_DIFF_MIN_INITIAL_FREE_BYTES,
                } if large_diff_profile else None,
                "no_workload_or_dataset_started": True,
                "blockers": blockers,
            }
        finally:
            if container_started:
                removed = command(["docker", "rm", "-f", container], check=False)
                if removed.returncode:
                    cleanup_errors.append(f"failed to remove {container}: {removed.stdout[-1000:]}")
    if cleanup_errors:
        raise RunError("preflight cleanup failed: " + "; ".join(cleanup_errors))
    memory_blockers, other_blockers, override_used = classify_memory_gate_blockers(
        report["blockers"], allow_memory_shortfall_once,
    )
    report["memory_gate_override_once"] = {
        "requested": allow_memory_shortfall_once,
        "used": override_used,
        "overridden_blockers": memory_blockers if override_used else [],
    }
    report_path = os.environ.get("PGTRICKLE_FFAVAIL_PREFLIGHT_REPORT")
    if report_path:
        destination = Path(report_path)
        if destination.exists():
            raise RunError(f"preflight evidence already exists: {destination}")
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2), flush=True)
    return 2 if other_blockers or (memory_blockers and not allow_memory_shortfall_once) else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, choices=ROWS, default=25_000_000)
    parser.add_argument("--mode", choices=("insert", "mixed", "both"), default="both")
    parser.add_argument("--strategy", choices=("locked", "shadow", "both"), default="both",
                        help="run one arm for staged qualification, or both for a matched comparison")
    parser.add_argument("--seed", type=int, default=1561)
    parser.add_argument("--image")
    parser.add_argument(
        "--large-diff-profile",
        action="store_true",
        help="explicitly opt into the 25M signed-image qualification profile",
    )
    parser.add_argument("--qualification-id", help=argparse.SUPPRESS)
    parser.add_argument("--host-data-dir", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--artifact-dir", type=Path)
    parser.add_argument("--build-timeout-seconds", type=int, default=7200)
    parser.add_argument("--writer-clients", type=int, default=2)
    parser.add_argument("--reader-clients", type=int, default=4)
    parser.add_argument("--batch-min", type=int, default=1000)
    parser.add_argument("--batch-max", type=int, default=20000)
    parser.add_argument("--keep-container", action="store_true")
    checks = parser.add_mutually_exclusive_group()
    checks.add_argument("--self-check", action="store_true", help="assert harness shape and percentile calculations, then exit")
    checks.add_argument("--preflight-only", action="store_true", help="verify the empty-PostgreSQL qualification profile, then exit")
    parser.add_argument(
        "--override-memory-gate-once", action="store_true",
        help="allow only the coordinator-authorized insert-shadow memory shortfall during preflight",
    )
    args = parser.parse_args()
    image_was_explicit = args.image is not None
    args.image = args.image or "pg_trickle_e2e:latest"
    max_diff_rows = LARGE_DIFF_IMAGE_LIMIT if args.large_diff_profile else DEFAULT_DIFF_IMAGE_LIMIT
    startup_settings = qualification_startup_settings(max_diff_rows)
    if args.self_check:
        self_check()
        print("self-check passed: topology, exact oracle comparison, workload parsing, plans, and percentiles")
        return 0
    if args.preflight_only:
        try:
            if args.large_diff_profile and (
                not image_was_explicit or not is_immutable_image_id(args.image)
            ):
                parser.error("--large-diff-profile preflight requires an explicit immutable sha256 image ID")
            if args.override_memory_gate_once and not memory_gate_override_authorized(
                args.rows, args.mode, args.strategy, args.qualification_id,
                os.environ.get(COORDINATOR_ID_ENV), os.environ.get(MEMORY_OVERRIDE_ENV),
            ):
                parser.error("memory gate override requires the matching coordinator-authorized 25M insert-shadow attempt")
            if args.large_diff_profile and args.override_memory_gate_once:
                parser.error("--large-diff-profile cannot use the consumed memory-gate override")
            return run_preflight_only(
                args.image,
                args.override_memory_gate_once,
                max_diff_rows,
                args.large_diff_profile,
            )
        except (RunError, OSError, ValueError, IndexError, subprocess.CalledProcessError) as exc:
            print(f"Preflight blocked: {exc}", file=sys.stderr)
            return 1
    if args.override_memory_gate_once:
        parser.error("--override-memory-gate-once is accepted only for the coordinator's preflight step")
    if args.large_diff_profile:
        if not image_was_explicit or not is_immutable_image_id(args.image):
            parser.error("--large-diff-profile requires an explicit immutable sha256 image ID")
        if (args.rows, args.mode, args.strategy) != (ROWS[-1], "insert", "shadow"):
            parser.error("--large-diff-profile is limited to the single 25M insert-shadow arm")
        if args.qualification_id != os.environ.get(COORDINATOR_ID_ENV):
            parser.error("--large-diff-profile requires the matching coordinator-authorized attempt ID")
    if not full_scale_run_authorized(args.rows, args.qualification_id, os.environ.get(COORDINATOR_ID_ENV)):
        parser.error("25M qualification arms must be launched by qualify-25m-1612.py")
    if args.batch_min < 1000 or args.batch_max > 20000 or args.batch_min > args.batch_max:
        parser.error("batch limits must satisfy 1000 <= batch-min <= batch-max <= 20000")
    if args.rows == 25_000_000 and args.build_timeout_seconds > 7200:
        parser.error("25M qualification attempts may not exceed the 7,200-second build budget")
    if args.qualification_id and not re.fullmatch(r"[A-Za-z0-9_.-]+", args.qualification_id):
        parser.error("qualification-id may contain only letters, digits, dot, underscore, and hyphen")
    for executable in ("docker", "psql", "pg_isready", "pgbench"):
        if shutil.which(executable) is None:
            raise RunError(f"required executable not found: {executable}")
    started = utc_now()
    load_timestamp = dt.datetime.fromisoformat(started).isoformat(sep=" ")
    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-{os.getpid()}"
    out = args.artifact_dir or RESULTS / run_id
    out.mkdir(parents=True, exist_ok=False)
    (out / "command.txt").write_text(" ".join(sys.argv) + "\n", encoding="utf-8")
    runner_bytes = Path(__file__).read_bytes()
    runner_sha256 = hashlib.sha256(runner_bytes).hexdigest()
    (out / "runner.py").write_bytes(runner_bytes)
    commit = command(["git", "rev-parse", "HEAD"], check=False).stdout.strip() or "unknown"
    source_diff = command(["git", "diff", "--binary", "HEAD", "--", "src", "tests"], check=False).stdout
    (out / "source-diff.patch").write_text(source_diff, encoding="utf-8")
    container = "ffavail-1561"
    data_dir: Path | None = None
    run_outputs: list[dict[str, Any]] = []
    host, port = "127.0.0.1", 0
    tailer: LogTailer | None = None
    active_disk_sampler: HostDiskSampler | None = None
    container_started = False
    qualification_profile: dict[str, Any] | None = None
    pin_buffer_setting_text: str | None = None
    profile_sources: dict[str, Any] | None = None
    postgres_startup_profile: dict[str, Any] | None = None
    wal_retention_profile: dict[str, Any] | None = None
    memory_override = memory_gate_override_authorized(
        args.rows, args.mode, args.strategy, args.qualification_id,
        os.environ.get(COORDINATOR_ID_ENV), os.environ.get(MEMORY_OVERRIDE_ENV),
    )
    try:
        data_dir = create_host_data_dir(args.host_data_dir)
        (data_dir / "pg").mkdir()
        password = new_database_password()
        free_before = shutil.disk_usage(data_dir).free
        initial_reserve = initial_disk_reserve_bytes(args.rows)
        required_initial_free = max(
            initial_reserve,
            LARGE_DIFF_MIN_INITIAL_FREE_BYTES if args.large_diff_profile else initial_reserve,
        )
        if free_before < required_initial_free:
            raise RunError(
                f"insufficient disk space before PostgreSQL setup: need at least {required_initial_free} free bytes "
                f"to preserve the 2.5x reserve for the largest accepted silver size, have {free_before}"
            )
        hardware = host_hardware(data_dir, args.image, container)
        (out / "hardware.json").write_text(json.dumps(hardware, indent=2) + "\n", encoding="utf-8")
        if not isinstance(hardware.get("docker_ncpu"), int) or hardware["docker_ncpu"] < CONTAINER_CPUS:
            raise RunError(f"Docker must expose at least {CONTAINER_CPUS} CPUs before qualification")
        if not docker_memory_exceeds_cap(hardware.get("docker_mem_total")) and not memory_override:
            raise RunError(
                f"Docker must expose more than {CONTAINER_MEMORY_BYTES} bytes to leave overhead beyond "
                f"the container cap; "
                f"it reports {hardware.get('docker_mem_total')} bytes"
            )
        if memory_override:
            (out / "memory-gate-override.json").write_text(json.dumps({
                "authorized_once": True,
                "qualification_id": args.qualification_id,
                "docker_memory_total_bytes": hardware.get("docker_mem_total"),
                "container_memory_cap_bytes": CONTAINER_MEMORY_BYTES,
            }, indent=2) + "\n", encoding="utf-8")
        image_inspect = command(["docker", "image", "inspect", args.image, "--format", "{{.Id}}"])
        if args.large_diff_profile and image_inspect.stdout.strip() != args.image:
            raise RunError("large-diff image ID did not resolve to the same immutable local image")
        existing = command(["docker", "ps", "-aq", "--filter", "name=^/ffavail-1561$"], check=False).stdout.strip()
        if existing:
            raise RunError(f"qualification container {container} already exists; inspect or clean it before starting another attempt")
        docker_args = ["docker", "run", "-d", "--name", container, "--shm-size=2g",
                       f"--cpus={CONTAINER_CPUS}", f"--memory={CONTAINER_MEMORY_BYTES}",
                       "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
                       "-v", f"{data_dir / 'pg'}:/var/lib/postgresql", args.image, "postgres"]
        if args.qualification_id:
            docker_args[2:2] = ["--label", f"pg_trickle.qualification_id={args.qualification_id}"]
        for setting in startup_settings:
            docker_args.extend(["-c", setting])
        docker_env = os.environ.copy()
        docker_env["POSTGRES_PASSWORD"] = password
        command(docker_args, env=docker_env)
        container_started = True
        hardware = host_hardware(data_dir, args.image, container)
        docker_vm_space = docker_vm_root_space(container)
        hardware["docker_vm_root_filesystem"] = docker_vm_space
        if docker_vm_space["free_bytes"] < required_initial_free:
            raise RunError(
                f"Docker VM root has {docker_vm_space['free_bytes']} free bytes, below the "
                f"{required_initial_free}-byte initial disk requirement"
            )
        container_host_config = (hardware.get("container_inspect") or {}).get("HostConfig", {})
        if (container_host_config.get("NanoCpus") != CONTAINER_CPUS * 1_000_000_000
                or container_host_config.get("Memory") != CONTAINER_MEMORY_BYTES
                or container_host_config.get("ShmSize") != 2 * 1024**3):
            raise RunError(
                f"expected Docker limits of {CONTAINER_CPUS} CPUs, 8 GiB RAM, and 2 GiB shared memory, "
                f"got NanoCpus={container_host_config.get('NanoCpus')} "
                f"Memory={container_host_config.get('Memory')} ShmSize={container_host_config.get('ShmSize')}"
            )
        (out / "hardware.json").write_text(json.dumps(hardware, indent=2) + "\n", encoding="utf-8")
        port_text = command(["docker", "port", container, "5432/tcp"]).stdout.strip().splitlines()[0]
        port = int(port_text.rsplit(":", 1)[1])
        wait_ready(host, port, 300)
        verify_exact_diff_comparator(host, port)
        frontier_oracle_preflight = verify_frontier_source_reconstruction(host, port)
        (out / "frontier-oracle-preflight.json").write_text(
            json.dumps(frontier_oracle_preflight, indent=2) + "\n", encoding="utf-8")
        tailer = LogTailer(container, out / "postgres-server.log")
        ext_version = psql_command(host, port, "SELECT current_setting('server_version') || E'\\t' || current_setting('pg_trickle.full_refresh_strategy')")
        pg_version, strategy_default = ext_version.split("\t", 1)
        if not pg_version.startswith("18.7"):
            raise RunError(f"qualification requires PostgreSQL 18.7, got {pg_version}")
        if strategy_default != "locked":
            raise RunError(f"expected full_refresh_strategy=locked, got {strategy_default}")
        qualification_profile, pin_buffer_setting_text, profile_sources = verify_qualification_profile(
            host, port, max_diff_rows
        )
        postgres_startup_profile = verify_qualification_startup_profile(host, port, startup_settings)
        wal_retention_profile = verify_wal_retention_profile(host, port)
        modes = ["insert", "mixed"] if args.mode == "both" else [args.mode]
        strategies = ["locked", "shadow"] if args.strategy == "both" else [args.strategy]
        global_run = 0
        interrupted = False
        for mode_index, mode in enumerate(modes):
            mode_seed = args.seed + mode_index * 101
            for strategy in strategies:
                global_run += 1
                case_dir = out / f"run-{global_run}-{mode}-{strategy}"
                case_dir.mkdir()
                case_started = utc_now()
                log_start = 0
                result: dict[str, Any] = {"run_id": global_run, "mode": mode, "strategy": strategy,
                                          "rows": args.rows, "seed": mode_seed, "started_at": case_started,
                                          "outcome": "INCOMPLETE"}
                write_runner_phase(case_dir, "workload")
                build_id_file = case_dir / "build-id.txt"
                jobs: Workloads | None = None
                disk_sampler = HostDiskSampler(data_dir, case_dir / "host-disk-samples.jsonl")
                active_disk_sampler = disk_sampler
                try:
                    requested_strategy = "shadow_required" if strategy == "shadow" else "locked"
                    set_full_refresh_strategy(host, port, requested_strategy)
                    result["requested_refresh_strategy"] = requested_strategy
                    setup_free_bytes = shutil.disk_usage(data_dir).free
                    setup_minimum_free = max(
                        initial_reserve,
                        LARGE_DIFF_MIN_INITIAL_FREE_BYTES if args.large_diff_profile else initial_reserve,
                    )
                    result["setup_headroom_preflight"] = {
                        "available_bytes_before_setup": setup_free_bytes,
                        "minimum_free_bytes": setup_minimum_free,
                        "sufficient": setup_free_bytes >= setup_minimum_free,
                    }
                    monitor_path = case_dir / "headroom-monitor.json"
                    soft_stop_free = initial_reserve + (
                        DISK_SOFT_STOP_BUFFER_BYTES if args.rows == ROWS[-1] else 0
                    )
                    write_headroom_monitor(monitor_path, initial_reserve, initial_reserve, soft_stop_free)
                    if not result["setup_headroom_preflight"]["sufficient"]:
                        raise RunError("disk free space fell below the preflight budget before initial dataset construction")
                    setup_started_at = utc_now()
                    topology = setup_run(host, port, global_run, args.rows, case_dir, load_timestamp)
                    setup_finished_at = utc_now()
                    result["setup_headroom_preflight"].update({
                        "started_at": setup_started_at,
                        "finished_at": setup_finished_at,
                        "samples_during_setup": disk_samples_between(
                            case_dir / "host-disk-samples.jsonl", setup_started_at, setup_finished_at),
                    })
                    result["topology"] = topology
                    result["workload_config"] = {
                        "silver_configured_refresh_mode": topology["silver_refresh_mode"],
                        "locked_full_request": "pgtrickle.reinitialize_stream_table and manual refresh in one transaction while workload is active",
                        "cdc_trigger_mode": "statement", "source_writer_clients": args.writer_clients,
                        "source_writer_target_tps": SOURCE_WRITER_RATE,
                        "other_writer_clients": 1, "other_writer_target_tps": OTHER_WRITER_RATE,
                        "unrelated_stream_schedule_seconds": 1,
                        "silver_reader_clients": args.reader_clients,
                        "gold_reader_clients": max(1, args.reader_clients // 2),
                        "batch_min_rows": args.batch_min, "batch_max_rows": args.batch_max,
                        "startup_warmup_seconds": 10,
                        "differential_cycle_writer_target_tps": 0.5,
                        "resource_sampler_interval_seconds": 10,
                        "host_disk_sampler_interval_seconds": 2,
                        "resource_sampler_parallel_workers": 0,
                        "resource_sampling_method": "relation sizes and pg_stat_all_tables.n_live_tup; WAL and temp I/O counters; pg_ls_tmpdir size; host data-mount free space; writer progress from pg_stat_activity; silver freshness from data_timestamp",
                        "lock_sampler_interval_seconds": 0.1,
                    }
                    free_before_refresh = shutil.disk_usage(data_dir).free
                    required_free_bytes = int(topology.get("silver", 0) * DISK_HEADROOM_FACTOR)
                    result["headroom"] = {
                        "available_bytes_before_refresh": free_before_refresh,
                        "required_2_5x_bytes": required_free_bytes,
                        "sufficient": free_before_refresh >= required_free_bytes,
                    }
                    write_headroom_monitor(
                        monitor_path, required_free_bytes, initial_reserve, soft_stop_free,
                    )
                    if not result["headroom"]["sufficient"]:
                        raise RunError(
                            "insufficient disk headroom before refresh: "
                            f"need {result['headroom']['required_2_5x_bytes']} bytes, "
                            f"have {free_before_refresh}"
                        )
                    log_start = tailer.offset()
                    script_paths = write_workload_files(case_dir / "scripts", global_run)
                    jobs = start_workloads(host, port, script_paths, case_dir, run=global_run,
                                           rows=args.rows, mode=mode, seed=mode_seed,
                                           timeout=args.build_timeout_seconds + 120,
                                           writer_clients=args.writer_clients, reader_clients=args.reader_clients,
                                           batch_min=args.batch_min, batch_max=args.batch_max)
                    time.sleep(10)
                    result["writer_startup"] = {
                        "initial_rows": args.rows,
                        "largest_committed_source_id": wait_for_source_writer(
                            host, port, global_run, args.rows, jobs),
                    }
                    refresh = run_locked(host, port, f"silver_{global_run}", args.build_timeout_seconds) if strategy == "locked" else run_shadow(
                        host, port, f"silver_{global_run}", run=global_run, timeout=args.build_timeout_seconds,
                        jobs=jobs, output=case_dir, build_id_out=build_id_file)
                    result["refresh"] = refresh
                    time.sleep(0.5)
                    refresh_log_end = tailer.offset()
                    with (out / "postgres-server.log").open("rb") as logfile:
                        logfile.seek(log_start)
                        refresh_log_slice = logfile.read(max(0, refresh_log_end - log_start))
                    result["refresh_plan_evidence"] = plan_witnesses(
                        refresh_log_slice, silver_schema=f"silver_{global_run}",
                        silver_pgt_id=topology["silver_pgt_id"], gold_schema=f"gold_{global_run}",
                        gold_pgt_id=topology["gold_pgt_id"],
                        start_epoch_us=refresh.get("started_epoch_us"),
                        end_epoch_us=refresh.get("finished_epoch_us"),
                        shadow_build=strategy == "shadow",
                    )
                    if strategy == "shadow":
                        result["catchup_telemetry"] = parse_shadow_catchup_events(refresh_log_slice)
                        writer_samples = pgbench_samples(case_dir, "writer")
                        if not writer_samples:
                            writer_samples = server_writer_samples(refresh_log_slice, "writer")
                        add_writer_rate_metrics(
                            result["catchup_telemetry"], writer_samples, mode,
                            args.batch_min, args.batch_max,
                        )
                        latest = refresh.get("latest", {})
                        max_pin = peak_catchup_pin_bytes(result["catchup_telemetry"])
                        result["catchup_telemetry"]["termination"] = {
                            "state": refresh.get("state"),
                            "reason_code": latest.get("error_code"),
                            "reason": latest.get("error_detail") or refresh.get("watchdog_reason"),
                            "progress_rounds": latest.get("catchup_rounds"),
                            "rounds_remaining_of_20": 20 - latest.get("catchup_rounds", 0),
                            "elapsed_ms": refresh.get("elapsed_ms"),
                            "approx_duration_budget_remaining_ms": 7_200_000 - refresh.get("elapsed_ms", 0),
                            "peak_reported_pin_bytes": max_pin,
                            "pin_budget_remaining_bytes": 16 * 1024 * 1024 * 1024 - max_pin,
                        }
                        (case_dir / "round-metrics.json").write_text(
                            json.dumps(result["catchup_telemetry"], indent=2) + "\n", encoding="utf-8")
                    if strategy == "locked":
                        jobs.stop_all()
                    result["refresh"] = refresh
                    try:
                        psql_command(host, port, f"SELECT pgtrickle.alter_stream_table('silver_{global_run}.umsatzstatistik', schedule => '7d')")
                        psql_command(host, port, f"SELECT pgtrickle.alter_stream_table('gold_{global_run}.umsatz_kunde_monat', schedule => '7d')")
                    except Exception as exc:
                        result["schedule_isolation_error"] = str(exc)
                    # Let the sampler commit its last observations before export.
                    time.sleep(1)
                    export_run_tables(host, port, global_run, case_dir)
                    if refresh.get("state") == "COMPLETED":
                        try:
                            result["oracle_immediate"] = create_oracle_and_compare(
                                host, port, global_run, case_dir, "immediate")
                        except Exception as exc:
                            result["oracle_immediate"] = {"passed": False, "error": str(exc)}
                        differential_log_start = tailer.offset()
                        try:
                            result["differential_cycles"] = run_differential_cycles(
                                host, port, global_run, mode, script_paths, case_dir,
                                mode_seed, min(args.build_timeout_seconds, 900))
                        except Exception as exc:
                            result["differential_cycles"] = {"passed": False, "error": str(exc)}
                            (case_dir / "differential-cycles.json").write_text(
                                json.dumps(result["differential_cycles"], indent=2) + "\n", encoding="utf-8")
                        time.sleep(0.5)
                        differential_log_end = tailer.offset()
                        with (out / "postgres-server.log").open("rb") as logfile:
                            logfile.seek(differential_log_start)
                            differential_log_slice = logfile.read(max(0, differential_log_end - differential_log_start))
                        result["differential_plan_evidence"] = plan_witnesses(
                            differential_log_slice, silver_schema=f"silver_{global_run}",
                            silver_pgt_id=topology["silver_pgt_id"], gold_schema=f"gold_{global_run}",
                            gold_pgt_id=topology["gold_pgt_id"],
                        )
                        cycle_counts = result.get("differential_cycles", {}).get("differential_cycles", {})
                        if cycle_counts.get("silver", 0) >= 5 and cycle_counts.get("gold", 0) >= 5:
                            try:
                                result["oracle_after_five_cycles"] = create_oracle_and_compare(
                                    host, port, global_run, case_dir, "after-five-cycles")
                            except Exception as exc:
                                result["oracle_after_five_cycles"] = {"passed": False, "error": str(exc)}
                        else:
                            result["oracle_after_five_cycles"] = {
                                "passed": False, "skipped": "fewer than five completed differential cycles"}
                    else:
                        result["oracle_immediate"] = {
                            "passed": False, "skipped": "refresh did not complete; no cutover occurred"}
                        result["differential_cycles"] = {
                            "passed": False, "skipped": "refresh did not complete; no cutover occurred"}
                        result["differential_plan_evidence"] = plan_witnesses(
                            b"", silver_schema=f"silver_{global_run}",
                            silver_pgt_id=topology["silver_pgt_id"], gold_schema=f"gold_{global_run}",
                            gold_pgt_id=topology["gold_pgt_id"],
                        )
                        result["oracle_after_five_cycles"] = {
                            "passed": False, "skipped": "refresh did not complete; no cutover occurred"}
                    export_run_tables(host, port, global_run, case_dir)
                    log_end = tailer.offset()
                    with (out / "postgres-server.log").open("rb") as logfile:
                        logfile.seek(log_start)
                        log_slice = logfile.read(max(0, log_end - log_start))
                    result["latencies_ms"], result["application_disruption"] = pgbench_latencies(
                        case_dir, refresh, log_slice)
                    result["lock_metrics"] = lock_wait_stats(case_dir / "lock-samples.tsv")
                    result["lock_wait_log_metrics"] = lock_wait_log_stats(
                        log_slice, case_dir / "build-status.jsonl",
                        result["lock_metrics"].get("shadow_worker_pid_samples", []),
                    )
                    result["resource_metrics"] = resource_stats(case_dir / "resource-samples.tsv")
                    result["unrelated_stream_metrics"] = unrelated_stream_metrics(
                        case_dir / "refresh-history.json", global_run, refresh)
                    result["host_disk_metrics"] = host_disk_stats(case_dir / "host-disk-samples.jsonl")
                    result["resource_evidence_complete"] = args.rows < 25_000_000 or (
                        result["resource_metrics"].get("samples", 0) >= 2
                        and result["resource_metrics"].get("temp_bytes_generated") is not None
                        and result["resource_metrics"].get("temp_files_generated") is not None
                        and result["resource_metrics"].get("wal_generated_bytes") is not None
                        and result["resource_metrics"].get("peaks", {}).get("pinned_buffer_bytes") is not None
                        and result["resource_metrics"].get("retention_pin_growth", {}).get("buffer_bytes_over_first_sample") is not None
                        and result["resource_metrics"].get("silver_staleness_ms", {}).get("samples", 0) > 0
                        and result["resource_metrics"].get("gold_refresh_age_ms", {}).get("samples", 0) > 0
                   and result.get("setup_headroom_preflight", {}).get("samples_during_setup", 0) > 0
                        and result["host_disk_metrics"].get("samples", 0) >= 2
                    )
                    result["workload_coverage"] = {
                        "source_writer_transactions": result["latencies_ms"].get("writer", {}).get("samples", 0),
                        "silver_reader_transactions": result["latencies_ms"].get("reader_silver", {}).get("samples", 0),
                        "gold_reader_transactions": result["latencies_ms"].get("reader_gold", {}).get("samples", 0),
                        "unrelated_stream_refreshes": result["resource_metrics"].get("unrelated_stream_progress", {}).get("completed_refreshes_during_sampling", 0),
                    }
                    result["workload_sql_errors"] = pgbench_sql_errors(case_dir)
                    result["workload_coverage"]["passed"] = all(
                        result["workload_coverage"][key] > 0
                        for key in ("source_writer_transactions", "silver_reader_transactions", "gold_reader_transactions", "unrelated_stream_refreshes")) and not result["workload_sql_errors"]
                    result["availability_acceptance"] = availability_acceptance(
                        args.rows, strategy, result["lock_metrics"], result["lock_wait_log_metrics"],
                        result["unrelated_stream_metrics"], result["resource_metrics"],
                        result["workload_coverage"], result["workload_sql_errors"],
                    )
                    result["plan_evidence"] = plan_witnesses(
                        log_slice, silver_schema=f"silver_{global_run}",
                        silver_pgt_id=topology["silver_pgt_id"], gold_schema=f"gold_{global_run}",
                        gold_pgt_id=topology["gold_pgt_id"], shadow_build=strategy == "shadow",
                    )
                    non_availability_passed = (
                        refresh.get("state") == "COMPLETED"
                        and result.get("oracle_immediate", {}).get("passed")
                        and result.get("oracle_after_five_cycles", {}).get("passed")
                        and result.get("differential_cycles", {}).get("passed")
                        and result.get("workload_coverage", {}).get("passed")
                        and result.get("resource_evidence_complete")
                        and (strategy != "shadow" or (
                            result.get("catchup_telemetry", {}).get("worker_configuration_verified")
                            and result.get("catchup_telemetry", {}).get("pending_probe_telemetry_complete")
                        ))
                    )
                    if non_availability_passed and result.get("availability_acceptance", {}).get("passed"):
                        result["outcome"] = "PASS"
                    elif (non_availability_passed
                          and result.get("availability_acceptance", {}).get("status") == "INCONCLUSIVE"):
                        result["outcome"] = "INCOMPLETE"
                    else:
                        result["outcome"] = "FAIL"
                except KeyboardInterrupt:
                    interrupted = True
                    result["outcome"] = "ABORTED"
                    result["error"] = "qualification run interrupted by operator"
                    if jobs is not None:
                        jobs.stop_all()
                    if strategy == "shadow" and build_id_file.exists() and "refresh" not in result:
                        build_id = int(build_id_file.read_text(encoding="utf-8").strip())
                        try:
                            psql_command(host, port,
                                f"SELECT pgtrickle.cancel_shadow_refresh('silver_{global_run}.umsatzstatistik')",
                                timeout=30)
                        except Exception as exc:
                            result["cancel_error"] = str(exc)
                        try:
                            latest = status_row(host, port, build_id)
                        except Exception as exc:
                            latest = None
                            result["status_error"] = str(exc)
                        result["refresh"] = {"state": "ABORTED", "build_id": build_id,
                                             "latest": latest}
                    elif "refresh" not in result:
                        result["refresh"] = {"state": "ABORTED", "error": result["error"]}
                    try:
                        export_run_tables(host, port, global_run, case_dir)
                    except Exception as exc:
                        result["raw_export_error"] = str(exc)
                except Exception as exc:
                    result["outcome"] = "ERROR"
                    result["error"] = str(exc)
                    try:
                        export_run_tables(host, port, global_run, case_dir)
                    except Exception:
                        pass
                result["finished_at"] = utc_now()
                result["artifact_path"] = str(case_dir.relative_to(ROOT))
                run_outputs.append(result)
                try:
                    cleanup_run(host, port, global_run)
                except Exception as exc:
                    result["cleanup_error"] = str(exc)
                finally:
                    disk_sampler.close()
                    active_disk_sampler = None
                (case_dir / "summary.json").write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
                if interrupted:
                    break
            if interrupted:
                break
        silver_sizes = [run.get("topology", {}).get("silver", 0) for run in run_outputs]
        silver_bytes = max(silver_sizes, default=0)
        scale_match = abs(silver_bytes - SILVER_SIZE_TARGET_BYTES) <= SILVER_SIZE_TOLERANCE * SILVER_SIZE_TARGET_BYTES
        headroom_sufficient = bool(run_outputs) and all(
            run.get("headroom", {}).get("sufficient", False) for run in run_outputs)
        full_scale = args.rows == 25_000_000 and args.mode == "both" and args.strategy == "both" and scale_match and headroom_sufficient
        all_pass = len(run_outputs) == len(modes) * len(strategies) and all(r.get("outcome") == "PASS" for r in run_outputs)
        evidence_complete = all(
            r.get("refresh_plan_evidence", {}).get("actual_analyze_buffer_plan_records", {}).get(
                "locked_full_refresh" if r.get("strategy") == "locked" else "bulk_build", 0) > 0
            for r in run_outputs)
        availability = {}
        for strategy in ("locked", "shadow"):
            attempts = [run for run in run_outputs if run.get("strategy") == strategy]
            completed = sum(run.get("refresh", {}).get("state") == "COMPLETED" for run in attempts)
            passed = sum(run.get("outcome") == "PASS" for run in attempts)
            availability[strategy] = {
                "attempts": len(attempts), "completed": completed, "passed_correctness_and_cycles": passed,
                "completion_rate_pct": round(100 * completed / len(attempts), 2) if attempts else None,
                "pass_rate_pct": round(100 * passed / len(attempts), 2) if attempts else None,
                "outcomes_in_denominator": [run.get("outcome") for run in attempts],
            }
        evidence_complete = evidence_complete and all(
            run.get("differential_plan_evidence", {}).get("actual_analyze_buffer_plan_records", {}).get("differential_refresh", 0) > 0
            and run.get("differential_plan_evidence", {}).get("actual_analyze_buffer_plan_records", {}).get("silver_differential_refresh", 0) > 0
            and run.get("differential_plan_evidence", {}).get("actual_analyze_buffer_plan_records", {}).get("gold_differential_refresh", 0) > 0
            and (run.get("strategy") != "shadow" or all(
                run.get("refresh_plan_evidence", {}).get("actual_analyze_buffer_plan_records", {}).get(phase, 0) > 0
                for phase in ("bulk_build", "catch_up", "downstream_diff_staging")))
            for run in run_outputs)
        evidence_complete = evidence_complete and all(run.get("resource_evidence_complete", False) for run in run_outputs)
        qualification = "SCALE_QUALIFIED" if full_scale and all_pass and evidence_complete else ("NOT_QUALIFIED" if args.rows < 25_000_000 else "INCOMPLETE")
        summary = {"run_id": run_id, "started_at": started, "finished_at": utc_now(), "rows": args.rows,
                   "mode": args.mode, "seed": args.seed, "commit_sha": commit, "pg_version": pg_version,
                   "initial_ingested_at": load_timestamp,
                   "default_full_refresh_strategy": strategy_default, "image": args.image,
                   "qualification_profile": qualification_profile,
                   "pin_buffer_setting_text": pin_buffer_setting_text,
                   "qualification_profile_sources": profile_sources,
                   "postgres_startup_profile": postgres_startup_profile,
                   "postgres_startup_profile_verified": postgres_startup_profile is not None,
                   "wal_retention_profile": wal_retention_profile,
                   "wal_retention_profile_verified": bool(wal_retention_profile and wal_retention_profile.get("verified")),
                   "disk_safety_profile": {
                       "initial_free_gate_bytes": LARGE_DIFF_MIN_INITIAL_FREE_BYTES if args.large_diff_profile else initial_reserve,
                       "protected_reserve_bytes": initial_reserve,
                       "soft_stop_buffer_bytes": DISK_SOFT_STOP_BUFFER_BYTES if args.rows == ROWS[-1] else 0,
                       "soft_stop_free_bytes": initial_reserve + (DISK_SOFT_STOP_BUFFER_BYTES if args.rows == ROWS[-1] else 0),
                       "sample_interval_seconds": 2,
                   },
                   "qualification_id": args.qualification_id,
                   "image_id": (hardware.get("container_inspect") or {}).get("Image"),
                   "source_diff_sha256": hashlib.sha256(source_diff.encode("utf-8")).hexdigest(),
                   "runner_sha256": runner_sha256,
                   "hardware_specs": {key: hardware.get(key) for key in (
                       "platform", "machine", "processor", "logical_cpus", "physical_cpus",
                       "memory_bytes", "data_mount_total_bytes", "docker_server_version",
                       "docker_ncpu", "docker_mem_total", "docker_disk_image",
                       "docker_vm_root_filesystem", "docker_storage_summary")},
                   "container_resource_limits": {
                       "cpus": (container_host_config.get("NanoCpus", 0) / 1_000_000_000),
                       "memory_bytes": container_host_config.get("Memory"),
                   },
                   "silver_bytes": silver_bytes, "silver_size_matches_11gb_within_15pct": scale_match,
                   "available_disk_bytes_before": free_before,
                   "initial_disk_reserve_bytes": initial_reserve,
                   "headroom_2_5x_sufficient_each_run": headroom_sufficient,
                   "headroom_2_5x_bytes": int(silver_bytes * DISK_HEADROOM_FACTOR), "evidence_complete": evidence_complete,
                   "qualification_status": qualification,
                   "availability": availability,
                   "runs": run_outputs, "artifact_path": str(out.relative_to(ROOT) if out.is_relative_to(ROOT) else out)}
        (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
        command_line = "python3 benchmarks/full-refresh-availability/run.py " + " ".join(sys.argv[1:])
        write_report_append(summary, command_line)
        print(json.dumps({"qualification_status": qualification, "artifact_dir": str(out),
                          "runs": [{"mode": r.get("mode"), "strategy": r.get("strategy"), "outcome": r.get("outcome")} for r in run_outputs]}, indent=2))
        return 0 if all_pass else 1
    finally:
        if "case_dir" in locals() and isinstance(case_dir, Path) and case_dir.exists():
            write_runner_phase(case_dir, "finalizing")
        if active_disk_sampler:
            active_disk_sampler.close()
        if tailer:
            tailer.close()
        if container_started and port:
            try:
                set_full_refresh_strategy(host, port, "locked")
            except Exception:
                pass
        if container_started and not args.keep_container:
            command(["docker", "rm", "-f", container], check=False)
        if not args.keep_container and data_dir is not None:
            shutil.rmtree(data_dir, ignore_errors=True)
        try:
            compress_raw_artifacts(out)
        except OSError as exc:
            print(f"WARNING: raw artifacts could not be compressed; uncompressed evidence is retained: {exc}", file=sys.stderr)
        if "case_dir" in locals() and isinstance(case_dir, Path) and case_dir.exists():
            write_runner_phase(case_dir, "finished")


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RunError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(3)

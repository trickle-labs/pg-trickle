#!/usr/bin/env python3
"""Execute direct TimescaleDB and pg_trickle extension ordering witnesses."""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from scripts import run_release_timescaledb_suite as release_suite
from scripts import timescaledb_compatibility as compatibility


ROOT = Path(__file__).resolve().parents[1]
SOURCE_CONFIG_ID = "timescaledb-pg18.7-2.31.2"
TARGET_CONFIG_ID = "timescaledb-pg18.7-2.32.3"
UPGRADE_ORDERS = {
    "timescaledb-first": ("timescaledb", "pg_trickle"),
    "pg-trickle-first": ("pg_trickle", "timescaledb"),
}
AGGREGATE_QUERY = (
    "SELECT time_bucket('1 day', ts) AS bucket, sum(v) AS total "
    "FROM upgrade_qual.h GROUP BY 1"
)
ROWS_QUERY = "SELECT id, ts, v FROM upgrade_qual.h"


class QualificationRun:
    def __init__(self, log_path: Path, platform_name: str, source_image: str, target_image: str):
        self.log_path = log_path
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log = log_path.open("x", encoding="utf-8")
        self.platform = platform_name
        self.source_image = source_image
        self.target_image = target_image
        self.container = ""
        self.volume = ""
        self.commands: list[dict[str, Any]] = []

    def close(self) -> None:
        self.log.close()

    def run(self, argv: list[str], *, check: bool = True) -> str:
        command = shlex.join(argv)
        self.log.write(f"$ {command}\n")
        self.log.flush()
        completed = subprocess.run(
            argv,
            cwd=ROOT,
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        self.log.write(completed.stdout)
        if completed.stdout and not completed.stdout.endswith("\n"):
            self.log.write("\n")
        self.log.write(f"[exit {completed.returncode}]\n")
        self.log.flush()
        self.commands.append({"argv": argv, "exit_code": completed.returncode})
        if check and completed.returncode != 0:
            raise RuntimeError(f"command failed ({completed.returncode}): {command}")
        return completed.stdout.strip()

    def sql(self, statement: str) -> str:
        return self.run([
            "docker", "exec", self.container, "psql", "-X", "-v", "ON_ERROR_STOP=1",
            "-U", "postgres", "-d", "postgres", "-Atqc", statement,
        ])

    def wait_ready(self) -> None:
        postmaster_start_time = ""
        stable_probes = 0
        for _ in range(120):
            self.run(["docker", "exec", self.container, "pg_isready", "-U", "postgres", "-d", "postgres"], check=False)
            if self.commands[-1]["exit_code"] == 0:
                current_start_time = self.run([
                    "docker", "exec", self.container, "psql", "-X", "-v", "ON_ERROR_STOP=1",
                    "-U", "postgres", "-d", "postgres", "-Atqc", "SELECT pg_postmaster_start_time()",
                ], check=False)
                if self.commands[-1]["exit_code"] == 0 and current_start_time:
                    stable_probes = stable_probes + 1 if current_start_time == postmaster_start_time else 1
                    postmaster_start_time = current_start_time
                else:
                    postmaster_start_time = ""
                    stable_probes = 0
                if stable_probes >= 3:
                    self.log.write(f"PostgreSQL is stable and ready (postmaster start {postmaster_start_time}).\n")
                    self.log.flush()
                    return
            else:
                postmaster_start_time = ""
                stable_probes = 0
            time.sleep(1)
        self.run(["docker", "logs", self.container], check=False)
        raise RuntimeError(f"PostgreSQL did not become ready in container {self.container}")

    def start_image(self, image: str) -> None:
        if self.container:
            self.run(["docker", "rm", "-f", self.container], check=False)
        self.run([
            "docker", "run", "-d", "--platform", self.platform,
            "--name", self.container, "--mount",
            f"type=volume,src={self.volume},dst=/var/lib/postgresql",
            "-e", "POSTGRES_PASSWORD=postgres", image,
        ])
        self.wait_ready()

    def switch_pg_trickle_package(self, package_dir: Path) -> None:
        library = package_dir / "usr/lib/postgresql/18/lib/pg_trickle.so"
        extension_dir = package_dir / "usr/share/postgresql/18/extension"
        if not library.is_file() or not extension_dir.is_dir():
            raise ValueError(f"candidate package is incomplete: {package_dir}")
        self.run(["docker", "stop", self.container])
        self.run([
            "docker", "cp", str(library),
            f"{self.container}:/usr/lib/postgresql/18/lib/pg_trickle.so",
        ])
        self.run([
            "docker", "cp", f"{extension_dir}/.",
            f"{self.container}:/usr/share/postgresql/18/extension/",
        ])
        self.run(["docker", "start", self.container])
        self.wait_ready()

    def install_historical_pg_trickle(self, package_dir: Path) -> None:
        historical_library = package_dir / "lib/pg_trickle.so"
        historical_extensions = package_dir / "extension"
        if not historical_library.is_file() or not historical_extensions.is_dir():
            raise ValueError(f"published v0.110.0 package is incomplete: {package_dir}")
        self.sql("SELECT pgtrickle.quiesce(60)")
        self.sql("DROP EXTENSION pg_trickle CASCADE")
        self.run([
            "docker", "exec", "--user", "root", self.container, "sh", "-c",
            "rm -f /usr/share/postgresql/18/extension/pg_trickle*",
        ])
        self.run(["docker", "stop", self.container])
        self.run([
            "docker", "cp", str(historical_library),
            f"{self.container}:/usr/lib/postgresql/18/lib/pg_trickle.so",
        ])
        self.run([
            "docker", "cp", f"{historical_extensions}/.",
            f"{self.container}:/usr/share/postgresql/18/extension/",
        ])
        self.run(["docker", "start", self.container])
        self.wait_ready()
        self.sql("CREATE EXTENSION pg_trickle VERSION '0.110.0'")

    def prepare_database(self, historical_package_dir: Path) -> None:
        timescaledb = self.sql("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
        if not timescaledb:
            self.sql("CREATE EXTENSION timescaledb")
            timescaledb = self.sql("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'")
        if timescaledb != "2.31.2":
            raise ValueError(f"expected TimescaleDB 2.31.2 before upgrade, observed {timescaledb}")

        self.install_historical_pg_trickle(historical_package_dir)
        if self.sql("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'") != "0.110.0":
            raise ValueError("initial extension catalog is not pg_trickle 0.110.0")
        if self.sql("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'") != "2.31.2":
            raise ValueError("TimescaleDB changed while installing the historical pg_trickle package")

        self.sql("CREATE SCHEMA upgrade_qual")
        self.sql(
            "CREATE TABLE upgrade_qual.h (id bigint NOT NULL, ts timestamptz NOT NULL, "
            "v integer NOT NULL, PRIMARY KEY (id, ts)); "
            "SELECT create_hypertable('upgrade_qual.h', by_range('ts', interval '30 days')); "
            "INSERT INTO upgrade_qual.h VALUES "
            "(1, '2026-01-05', 10), (2, '2026-02-10', 20), (3, '2026-03-05', 30); "
            "ALTER TABLE upgrade_qual.h SET "
            "(timescaledb.enable_columnstore, timescaledb.orderby = 'ts, id')"
        )
        chunk = self.sql(
            "SELECT format('%I.%I', chunk_schema, chunk_name) "
            "FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = 'upgrade_qual' AND hypertable_name = 'h' "
            "ORDER BY range_start LIMIT 1"
        )
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", chunk):
            raise ValueError(f"unexpected logical chunk identifier: {chunk!r}")
        self.sql(f"CALL convert_to_columnstore('{chunk}'::regclass)")
        self.sql(
            "SELECT pgtrickle.create_stream_table('upgrade_qual.fast', "
            f"$q${AGGREGATE_QUERY}$q$, '1h', 'DIFFERENTIAL')"
        )
        self.sql(
            "SELECT pgtrickle.create_stream_table('upgrade_qual.slow', "
            f"$q${ROWS_QUERY}$q$, '1h', 'DIFFERENTIAL')"
        )
        self.assert_exact()
        if self.sql("SELECT count(*) FROM timescaledb_information.chunks "
                    "WHERE hypertable_schema = 'upgrade_qual' AND hypertable_name = 'h' "
                    "AND is_compressed") != "1":
            raise ValueError("expected one preexisting compressed/columnstore chunk")

        self.sql("INSERT INTO upgrade_qual.h VALUES (4, '2026-03-06', 40)")
        self.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")
        self.sql("INSERT INTO upgrade_qual.h VALUES (5, '2026-03-07', 50)")
        state = self.state()
        if state["frontier_count"] != 2 or state["pending_buffer_rows"] < 1:
            raise ValueError(f"fixture did not establish independent pending consumers: {state}")

    def state(self) -> dict[str, Any]:
        consumers = self.sql(
            "SELECT string_agg(pgt_name::text || '|' || pgt_id::text || '|' || pgt_relid::text || '|' || "
            "md5(defining_query) || '|' || status || '|' || "
            "coalesce(frontier::text, 'NULL'), ';' ORDER BY pgt_name) "
            "FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'upgrade_qual'"
        )
        consumer_reinit_state = self.sql(
            "SELECT string_agg(pgt_name::text || '|' || needs_reinit::text, ';' ORDER BY pgt_name) "
            "FROM pgtrickle.pgt_stream_tables WHERE pgt_schema = 'upgrade_qual'"
        )
        frontier_count = int(self.sql(
            "SELECT count(DISTINCT frontier) FROM pgtrickle.pgt_stream_tables "
            "WHERE pgt_schema = 'upgrade_qual'"
        ))
        frontier_nonnull_count = int(self.sql(
            "SELECT count(frontier) FROM pgtrickle.pgt_stream_tables "
            "WHERE pgt_schema = 'upgrade_qual'"
        ))
        stable_name = self.sql(
            "SELECT source_relid::text || '|' || source_stable_name FROM pgtrickle.pgt_change_tracking "
            "WHERE source_relid = 'upgrade_qual.h'::regclass"
        )
        stable_name_parts = stable_name.split("|", maxsplit=1)
        if (
            len(stable_name_parts) != 2
            or not re.fullmatch(r"\d+", stable_name_parts[0])
            or not re.fullmatch(r"[A-Za-z0-9_]+", stable_name_parts[1])
        ):
            raise ValueError(f"unexpected CDC stable name: {stable_name!r}")
        source_relation_oid, source_stable_name = stable_name_parts
        pending = int(self.sql(
            f"SELECT count(*) FROM pgtrickle_changes.changes_{source_stable_name} "
            "WHERE action IS DISTINCT FROM 'S'"
        ))
        members = self.sql(
            "SELECT string_agg(format('%s|%s|%s|%s|%s|%s|%s', "
            "format('%I.%I', chunk_schema, chunk_name)::regclass::oid, chunk_schema, chunk_name, "
            "pg_relation_filenode(format('%I.%I', chunk_schema, chunk_name)::regclass), "
            "range_start, range_end, is_compressed), ';' ORDER BY range_start) "
            "FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = 'upgrade_qual' AND hypertable_name = 'h'"
        )
        member_oids = _logical_member_oids(members, source_relation_oid)
        capture_inventory = _validate_capture_inventory(
            source_stable_name,
            source_relation_oid,
            member_oids,
            self.sql(
                "WITH RECURSIVE members(oid) AS ("
                "SELECT 'upgrade_qual.h'::regclass::oid UNION ALL "
                "SELECT i.inhrelid FROM pg_inherits i JOIN members m ON i.inhparent = m.oid) "
                "SELECT string_agg(format('%s|%s|%s|%s|%s|%s|%s', t.tgrelid, t.tgname, "
                "t.tgfoid, n.nspname, p.proname, t.tgenabled, t.tgtype), ';' "
                "ORDER BY t.tgrelid, t.tgname) "
                "FROM members m JOIN pg_trigger t ON t.tgrelid = m.oid AND NOT t.tgisinternal "
                "JOIN pg_proc p ON p.oid = t.tgfoid JOIN pg_namespace n ON n.oid = p.pronamespace "
                "WHERE t.tgname LIKE 'pg_trickle_cdc_%'"
            ),
        )
        return {
            "consumer_state": consumers,
            "consumer_reinit_state": consumer_reinit_state,
            "postgres_version": self.sql("SELECT current_setting('server_version')"),
            "source_relation_identity": stable_name_parts[0],
            "source_stable_name": source_stable_name,
            "capture_trigger_inventory": capture_inventory,
            "frontier_count": frontier_count,
            "frontier_nonnull_count": frontier_nonnull_count,
            "pending_buffer_rows": pending,
            "logical_members": members,
        }

    def refresh(self, name: str, *, expected: str) -> str:
        self.sql(f"SELECT pgtrickle.refresh_stream_table('{name}')")
        action = self.sql(
            "SELECT h.action || '|' || h.status || '|' || h.merge_strategy_used || '|' || "
            "h.was_full_fallback::text || '|' || coalesce(h.refresh_reason, 'NULL') || '|' || "
            "st.requested_refresh_mode || '|' || st.effective_refresh_mode || '|' || st.refresh_mode "
            "FROM pgtrickle.pgt_refresh_history h "
            "JOIN pgtrickle.pgt_stream_tables st USING (pgt_id) "
            f"WHERE st.pgt_schema || '.' || st.pgt_name = '{name}' "
            "ORDER BY h.refresh_id DESC LIMIT 1"
        )
        expected_reinitialize = "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL"
        fields = action.split("|")
        valid_differential = (
            len(fields) == 8
            and fields[0:2] == ["DIFFERENTIAL", "COMPLETED"]
            and fields[2] not in {"FULL", "TOP_K"}
            and fields[3:] == ["false", "NULL", "DIFFERENTIAL", "DIFFERENTIAL", "DIFFERENTIAL"]
        )
        if expected == "REINITIALIZE":
            valid = action == expected_reinitialize
        elif expected == "DIFFERENTIAL":
            valid = valid_differential
        else:
            valid = False
        if not valid:
            raise ValueError(f"unexpected refresh evidence for {name}: {action}")
        self.assert_exact(name)
        return action

    def assert_exact(self, name: str | None = None) -> None:
        comparisons = {
            "upgrade_qual.fast": (AGGREGATE_QUERY, "bucket, total"),
            "upgrade_qual.slow": (ROWS_QUERY, "id, ts, v"),
        }
        selected = {name: comparisons[name]} if name else comparisons
        for stream, (query, columns) in selected.items():
            exact = self.sql(
                "SELECT NOT EXISTS ("
                f"(SELECT {columns} FROM ({query}) native EXCEPT ALL SELECT {columns} FROM {stream}) "
                "UNION ALL "
                f"(SELECT {columns} FROM {stream} EXCEPT ALL SELECT {columns} FROM ({query}) native)"
                ")"
            )
            if exact != "t":
                raise ValueError(f"native-query multiset mismatch for {stream}: {exact}")

    def upgrade_timescaledb(self) -> None:
        self.sql("ALTER EXTENSION timescaledb UPDATE TO '2.32.3'")
        if self.sql("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'") != "2.32.3":
            raise ValueError("TimescaleDB extension catalog did not reach 2.32.3")

    def upgrade_pg_trickle(self, candidate_version: str) -> None:
        self.sql(f"ALTER EXTENSION pg_trickle UPDATE TO '{candidate_version}'")
        if self.sql("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'") != candidate_version:
            raise ValueError(f"pg_trickle extension catalog did not reach {candidate_version}")
        if self.sql("SELECT pgtrickle.version()") != candidate_version:
            raise ValueError("restarted backend did not load the candidate pg_trickle package")
        self.sql("SELECT pgtrickle.rebuild_cdc_triggers()")

    def catch_up_and_verify(self) -> dict[str, Any]:
        # Hold scheduled dispatch while the capture gate is reopened so each
        # consumer's protected recovery remains an explicit witness.
        self.sql("SELECT pgtrickle.pause_scheduler(ARRAY['upgrade_qual.fast', 'upgrade_qual.slow'])")
        self.sql("SELECT pgtrickle.resume_all()")
        before = self.state()
        if (
            before["consumer_reinit_state"] != "fast|true;slow|false"
            or before["frontier_count"] != 2
            or before["frontier_nonnull_count"] != 2
            or before["pending_buffer_rows"] < 1
        ):
            raise ValueError(f"upgrade did not retain pending consumers for protected recovery: {before}")
        actions = {"upgrade_qual.fast": self.refresh("upgrade_qual.fast", expected="REINITIALIZE")}
        after_fast_reinit = self.state()
        slow_before = next((row for row in before["consumer_state"].split(";") if row.startswith("slow|")), None)
        slow_after = next((row for row in after_fast_reinit["consumer_state"].split(";") if row.startswith("slow|")), None)
        if (
            after_fast_reinit["consumer_reinit_state"] != "fast|false;slow|false"
            or after_fast_reinit["frontier_count"] != 2
            or after_fast_reinit["frontier_nonnull_count"] != 2
            or after_fast_reinit["pending_buffer_rows"] < 1
            or slow_after is None
            or slow_after != slow_before
        ):
            raise ValueError(f"protected rollup recovery did not preserve the slow consumer's CDC: {after_fast_reinit}")
        # Keep this frontier and its CDC until execution-boundary reconciliation
        # establishes the slow consumer's protected baseline as well.
        actions["upgrade_qual.slow"] = self.refresh("upgrade_qual.slow", expected="REINITIALIZE")
        after = self.state()
        if (
            after["consumer_reinit_state"] != "fast|false;slow|false"
            or after["pending_buffer_rows"] != 0
            or after["frontier_nonnull_count"] != 2
        ):
            raise ValueError(f"consumer catch-up did not drain only satisfied CDC: {after}")
        self.sql("INSERT INTO upgrade_qual.h VALUES (6, '2026-03-07 12:00:00+00', 60)")
        later = {
            "upgrade_qual.fast": self.refresh("upgrade_qual.fast", expected="DIFFERENTIAL"),
            "upgrade_qual.slow": self.refresh("upgrade_qual.slow", expected="DIFFERENTIAL"),
        }
        return {
            "before_catch_up": before,
            "after_fast_reinit": after_fast_reinit,
            "after_catch_up": after,
            "refreshes": actions,
            "later_refreshes": later,
        }


def _candidate_version(package_dir: Path) -> str:
    control = package_dir / "usr/share/postgresql/18/extension/pg_trickle.control"
    match = re.search(r"^default_version\s*=\s*'([^']+)'\s*$", control.read_text(encoding="utf-8"), re.MULTILINE)
    if not match:
        raise ValueError(f"cannot read candidate pg_trickle version from {control}")
    return match.group(1)


def _logical_member_oids(members: str, source_relation_oid: str) -> set[str]:
    member_oids = {source_relation_oid}
    for member in members.split(";"):
        if not member:
            continue
        fields = member.split("|")
        if len(fields) != 7 or not re.fullmatch(r"\d+", fields[0]) or not re.fullmatch(r"\d+", fields[3]):
            raise ValueError(f"unexpected logical chunk identity or filenode: {member!r}")
        member_oids.add(fields[0])
    if len(member_oids) < 3:
        raise ValueError(f"expected at least two logical chunks, observed {len(member_oids) - 1}")
    return member_oids


def _validate_capture_inventory(
    stable_name: str,
    source_relation_oid: str,
    member_oids: set[str],
    inventory: str,
) -> str:
    expected_functions = {
        f"pg_trickle_cdc_{stable_name}": f"pg_trickle_cdc_fn_{stable_name}",
        f"pg_trickle_cdc_truncate_{stable_name}": f"pg_trickle_cdc_truncate_fn_{stable_name}",
    }
    if not inventory:
        raise ValueError("CDC trigger inventory is empty")
    dml_relations: set[str] = set()
    truncate_relations: set[str] = set()
    for entry in inventory.split(";"):
        try:
            relation_oid, trigger_name, _, function_schema, function_name, enabled, trigger_type = entry.split("|")
        except ValueError as error:
            raise ValueError(f"malformed CDC trigger inventory entry: {entry!r}") from error
        if (
            relation_oid not in member_oids
            or function_schema != "pgtrickle_changes"
            or expected_functions.get(trigger_name) != function_name
            or enabled not in {"O", "A"}
        ):
            raise ValueError(f"unexpected CDC trigger/function identity: {entry!r}")
        if trigger_name == f"pg_trickle_cdc_truncate_{stable_name}":
            if relation_oid != source_relation_oid or trigger_type != "32":
                raise ValueError(f"invalid root TRUNCATE CDC trigger shape: {entry!r}")
            truncate_relations.add(relation_oid)
        else:
            if trigger_name != f"pg_trickle_cdc_{stable_name}" or trigger_type != "29":
                raise ValueError(f"unexpected hypertable DML CDC trigger shape: {entry!r}")
            dml_relations.add(relation_oid)
    if dml_relations != member_oids:
        raise ValueError(
            "CDC DML trigger inventory does not cover every logical source member: "
            f"expected {sorted(member_oids)}, observed {sorted(dml_relations)}"
        )
    if truncate_relations != {source_relation_oid}:
        raise ValueError("CDC trigger inventory must include one root TRUNCATE capture trigger")
    return inventory


def run_order(
    *,
    order: str,
    platform_name: str,
    source_image: str,
    target_image: str,
    historical_package_dir: Path,
    candidate_package_dir: Path,
    output_dir: Path,
    run_id: str,
    run_attempt: str,
) -> dict[str, Any]:
    suffix = re.sub(r"[^a-zA-Z0-9-]", "-", f"{run_id}-{run_attempt}-{platform_name.rsplit('/', 1)[-1]}-{order}")[:55]
    qualification = QualificationRun(
        output_dir / f"{order}.log", platform_name, source_image, target_image
    )
    qualification.container = f"pgt-upgrade-{suffix}"
    qualification.volume = f"pgt-upgrade-{suffix}"
    report: dict[str, Any] = {
        "order": order,
        "operation_order": list(UPGRADE_ORDERS[order]),
        "platform": platform_name,
        "source_image": source_image,
        "target_image": target_image,
        "status": "failed",
        "commands": qualification.commands,
    }
    try:
        for kind, name in (("container", qualification.container), ("volume", qualification.volume)):
            existing = qualification.run(["docker", kind, "inspect", name], check=False)
            if qualification.commands[-1]["exit_code"] == 0:
                raise ValueError(f"refusing to reuse existing Docker {kind} {name}: {existing}")
        qualification.run(["docker", "volume", "create", qualification.volume])
        qualification.start_image(source_image)
        qualification.prepare_database(historical_package_dir)
        before = qualification.state()
        if (
            before["consumer_reinit_state"] != "fast|false;slow|false"
            or before["frontier_count"] != 2
            or before["frontier_nonnull_count"] != 2
            or before["pending_buffer_rows"] < 1
        ):
            raise ValueError(f"pre-upgrade independent pending frontier fixture is invalid: {before}")
        if not before["postgres_version"].startswith("18.7 "):
            raise ValueError(f"expected PostgreSQL 18.7 before upgrade, observed {before['postgres_version']}")
        if "t" not in qualification.sql(
            "SELECT string_agg(is_compressed::text, ',') "
            "FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = 'upgrade_qual' AND hypertable_name = 'h'"
        ):
            raise ValueError("compressed chunk is not present in the upgrade fixture")
        if qualification.sql("SELECT pgtrickle.quiesce(60)") != "t":
            raise ValueError("pg_trickle did not quiesce before extension upgrades")
        if qualification.sql("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'") != "0.110.0":
            raise ValueError("pg_trickle did not begin at the published v0.110.0 package")

        candidate_version = _candidate_version(candidate_package_dir)
        expected_after_timescaledb = dict(before)
        expected_after_timescaledb["consumer_reinit_state"] = "fast|true;slow|false"
        if order == "timescaledb-first":
            qualification.start_image(target_image)
            qualification.upgrade_timescaledb()
            after_timescaledb = qualification.state()
            if after_timescaledb != expected_after_timescaledb:
                raise ValueError(
                    "TimescaleDB update did not preserve pending state and mark only the "
                    f"time_bucket rollup for reinitialization: {before} -> {after_timescaledb}"
                )
            qualification.upgrade_pg_trickle(candidate_version)
        else:
            qualification.switch_pg_trickle_package(candidate_package_dir)
            qualification.upgrade_pg_trickle(candidate_version)
            after_pg_trickle = qualification.state()
            if after_pg_trickle != before:
                raise ValueError(f"pg_trickle update changed pending consumer state: {before} -> {after_pg_trickle}")
            qualification.start_image(target_image)
            qualification.upgrade_timescaledb()
            after_timescaledb = qualification.state()
            if after_timescaledb != expected_after_timescaledb:
                raise ValueError(
                    "TimescaleDB update did not preserve pending state and mark only the "
                    f"time_bucket rollup for reinitialization: {before} -> {after_timescaledb}"
                )

        after_upgrades = qualification.state()
        if after_upgrades != expected_after_timescaledb:
            raise ValueError(f"extension ordering changed pending consumer state: {expected_after_timescaledb} -> {after_upgrades}")
        if qualification.sql("SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'") != candidate_version:
            raise ValueError("final pg_trickle extension version mismatch")
        if qualification.sql("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'") != "2.32.3":
            raise ValueError("final TimescaleDB extension version mismatch")
        refresh_evidence = qualification.catch_up_and_verify()
        report.update({
            "status": "passed",
            "candidate_pg_trickle_version": candidate_version,
            "initial_pg_trickle_version": "0.110.0",
            "initial_timescaledb_version": "2.31.2",
            "final_timescaledb_version": "2.32.3",
            "initial_state": before,
            "state_after_upgrades": after_upgrades,
            "refresh_evidence": refresh_evidence,
        })
        qualification.run(["docker", "rm", "-f", qualification.container])
        qualification.run(["docker", "volume", "rm", qualification.volume])
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        report["failure"] = str(error)
        report["failed_container"] = qualification.container
        report["failed_volume"] = qualification.volume
        report["commands"] = qualification.commands
        raise
    finally:
        qualification.close()
    return report


def qualify(args: argparse.Namespace) -> int:
    matrix = compatibility.load_matrix(args.matrix)
    source_config = compatibility.configuration(matrix, SOURCE_CONFIG_ID)
    target_config = compatibility.configuration(matrix, TARGET_CONFIG_ID)
    if source_config["kind"] != "timescaledb" or target_config["timescaledb_version"] != "2.32.3":
        raise ValueError("upgrade-order qualification requires the pinned 2.31.2 to 2.32.3 pair")
    platform_name = os.environ.get("DOCKER_PLATFORM")
    if platform_name not in source_config["supported_architectures"]:
        raise ValueError(f"unsupported upgrade-order test platform: {platform_name!r}")
    candidate_package_dir = args.candidate_package_dir
    expected_commit = os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT") or os.environ.get("GITHUB_SHA")
    if not expected_commit:
        raise ValueError("candidate commit identity is missing")
    source_package = release_suite.verify_candidate_image(
        source_config, source_config["e2e_image"], candidate_package_dir, platform_name
    )
    target_package = release_suite.verify_candidate_image(
        target_config, target_config["e2e_image"], candidate_package_dir, platform_name
    )
    source_image = release_suite.image_identity(source_config, source_config["e2e_image"], platform_name)
    target_image = release_suite.image_identity(target_config, target_config["e2e_image"], platform_name)
    if source_package["candidate_commit"] != expected_commit or target_package["candidate_commit"] != expected_commit:
        raise ValueError("source/target upgrade images do not use the exact candidate package")

    output_dir = args.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    historical_package_dir, historical_package = release_suite.stage_pg_trickle_upgrade_source(
        output_dir, platform_name
    )
    report_path = output_dir / "qualification.json"
    if report_path.exists() or report_path.is_symlink():
        raise FileExistsError(f"refusing to overwrite upgrade-order evidence: {report_path}")
    run_id = os.environ.get("PGT_EXPECTED_RUN_ID", "local")
    run_attempt = os.environ.get("PGT_EXPECTED_RUN_ATTEMPT", "1")
    results = []
    failure: str | None = None
    try:
        for order in UPGRADE_ORDERS:
            results.append(run_order(
                order=order,
                platform_name=platform_name,
                source_image=source_config["e2e_image"],
                target_image=target_config["e2e_image"],
                historical_package_dir=historical_package_dir,
                candidate_package_dir=candidate_package_dir,
                output_dir=output_dir,
                run_id=run_id,
                run_attempt=run_attempt,
            ))
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        failure = str(error)
    report = {
        "schema_version": 1,
        "status": "passed" if failure is None else "failed",
        "candidate_commit": expected_commit,
        "platform": platform_name,
        "postgres_version": source_config["postgres_version"],
        "timescaledb_upgrade": "2.31.2 -> 2.32.3 (direct image and extension update)",
        "historical_pg_trickle_package": historical_package,
        "candidate_package_payload_sha256": source_package["package_payload_sha256"],
        "candidate_package": source_package,
        "source_image": source_image,
        "target_image": target_image,
        "orders": results,
        "failure": failure,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    with report_path.open("x", encoding="utf-8") as output:
        output.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(f"TimescaleDB upgrade-order report: {report_path}")
    return 0 if failure is None else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-package-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--matrix", type=Path, default=compatibility.MATRIX_PATH)
    args = parser.parse_args(argv)
    try:
        return qualify(args)
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

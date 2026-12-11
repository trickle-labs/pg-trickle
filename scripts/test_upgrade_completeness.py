#!/usr/bin/env python3
"""Unit and regression tests for scripts/check_upgrade_completeness.sh."""

from __future__ import annotations

import pathlib
import subprocess
import tempfile
import unittest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
SCRIPT_PATH = ROOT_DIR / "scripts" / "check_upgrade_completeness.sh"


def _write_fixture(
    base_dir: pathlib.Path,
    from_ver: str,
    to_ver: str,
    old_sql: str,
    new_sql: str,
    upgrade_sql: str,
) -> None:
    archive_dir = base_dir / "sql" / "archive"
    archive_dir.mkdir(parents=True, exist_ok=True)
    (archive_dir / f"pg_trickle--{from_ver}.sql").write_text(
        old_sql, encoding="utf-8"
    )
    (archive_dir / f"pg_trickle--{to_ver}.sql").write_text(
        new_sql, encoding="utf-8"
    )
    (base_dir / "sql" / f"pg_trickle--{from_ver}--{to_ver}.sql").write_text(
        upgrade_sql, encoding="utf-8"
    )


class TestUpgradeCompleteness(unittest.TestCase):
    def _run_checker(
        self, cwd: pathlib.Path, from_ver: str, to_ver: str
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(SCRIPT_PATH), from_ver, to_ver],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            check=False,
        )

    def test_detects_missing_procedure(self) -> None:
        old_sql = "CREATE TABLE pgtrickle.t (id int);\n"
        new_sql = (
            old_sql
            + "CREATE PROCEDURE pgtrickle.rebuild_thing() LANGUAGE SQL AS $$ SELECT 1; $$;\n"
        )
        upgrade_sql = "-- empty upgrade\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _write_fixture(root, "0.109.0", "0.109.1", old_sql, new_sql, upgrade_sql)
            res = self._run_checker(root, "0.109.0", "0.109.1")
        self.assertNotEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertIn("rebuild_thing", res.stdout)

    def test_detects_modified_view_enforced_v109_and_warns_pre_v109(self) -> None:
        old_sql = "CREATE VIEW pgtrickle.v_info AS SELECT 1 AS a;\n"
        new_sql = "CREATE VIEW pgtrickle.v_info AS SELECT 1 AS a, 2 AS b;\n"
        upgrade_sql = "-- forgot view update\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _write_fixture(root, "0.108.3", "0.109.0", old_sql, new_sql, upgrade_sql)
            res_enforced = self._run_checker(root, "0.108.3", "0.109.0")

            _write_fixture(root, "0.108.2", "0.108.3", old_sql, new_sql, upgrade_sql)
            res_warn = self._run_checker(root, "0.108.2", "0.108.3")

        self.assertNotEqual(res_enforced.returncode, 0, res_enforced.stdout)
        self.assertIn("modified view pgtrickle.v_info", res_enforced.stdout)
        self.assertEqual(res_warn.returncode, 0, res_warn.stdout)
        self.assertIn("WARN (pre-0.109.0)", res_warn.stdout)

    def test_detects_strict_mismatch_enforced_v109_and_warns_pre_v109(self) -> None:
        old_sql = "CREATE FUNCTION pgtrickle.existing_fn() RETURNS int LANGUAGE SQL AS $$ SELECT 1; $$;\n"
        new_fn = (
            "CREATE FUNCTION pgtrickle.helper_fn(x int) RETURNS int\n"
            "LANGUAGE SQL STRICT AS $$ SELECT x; $$;\n"
        )
        upgrade_non_strict = (
            "CREATE OR REPLACE FUNCTION pgtrickle.helper_fn(x int) RETURNS int\n"
            "LANGUAGE SQL AS $$ SELECT x; $$;\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _write_fixture(
                root,
                "0.108.3",
                "0.109.0",
                old_sql,
                old_sql + new_fn,
                upgrade_non_strict,
            )
            res_enforced = self._run_checker(root, "0.108.3", "0.109.0")

            _write_fixture(
                root,
                "0.108.2",
                "0.108.3",
                old_sql,
                old_sql + new_fn,
                upgrade_non_strict,
            )
            res_warn = self._run_checker(root, "0.108.2", "0.108.3")

        self.assertNotEqual(res_enforced.returncode, 0, res_enforced.stdout)
        self.assertIn("STRICT mismatch", res_enforced.stdout)
        self.assertEqual(res_warn.returncode, 0, res_warn.stdout)
        self.assertIn("WARN (pre-0.109.0)", res_warn.stdout)

    def test_passes_when_procedure_view_and_strict_match(self) -> None:
        old_sql = "CREATE VIEW pgtrickle.v_info AS SELECT 1 AS a;\n"
        new_proc = "CREATE PROCEDURE pgtrickle.rebuild_thing() LANGUAGE SQL AS $$ SELECT 1; $$;\n"
        new_view = "CREATE VIEW pgtrickle.v_info AS SELECT 1 AS a, 2 AS b;\n"
        new_fn = (
            "CREATE FUNCTION pgtrickle.helper_fn(x int) RETURNS int\n"
            "LANGUAGE SQL STRICT AS $$ SELECT x; $$;\n"
        )
        upgrade_sql = new_proc + new_view.replace("CREATE VIEW", "CREATE OR REPLACE VIEW") + new_fn
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _write_fixture(
                root,
                "0.109.0",
                "0.109.1",
                old_sql,
                new_view + new_proc + new_fn,
                upgrade_sql,
            )
            res = self._run_checker(root, "0.109.0", "0.109.1")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_v01090_incoming_migrations_pass(self) -> None:
        for from_ver in ("0.108.3", "0.108.4"):
            with self.subTest(from_ver=from_ver):
                res = self._run_checker(ROOT_DIR, from_ver, "0.109.0")
                self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_repair_v01090_script_is_in_place_and_non_destructive(self) -> None:
        repair_sql = (ROOT_DIR / "scripts" / "repair_v01090_upgrade.sql").read_text(
            encoding="utf-8"
        )
        self.assertIn("CREATE OR REPLACE FUNCTION pgtrickle._centroid_init(", repair_sql)
        self.assertNotIn("DROP FUNCTION", repair_sql.upper())
        self.assertNotIn("DROP AGGREGATE", repair_sql.upper())
        self.assertNotIn("ALTER EXTENSION PG_TRICKLE DROP", repair_sql.upper())


if __name__ == "__main__":
    unittest.main()

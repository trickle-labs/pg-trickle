"""The archive must never hide drift in raw pgrx output."""

import contextlib
import io
import shutil
import tempfile
import unittest
from pathlib import Path

import check_sql_api_policy as api
import stage_package_sql


class PackageSqlTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.package = Path(temp.name)
        self.archive = api.default_archive_sql_path()
        self.generated = self.package / self.archive.name
        self.generated.write_bytes(b"-- pgrx source locations\n" + self.archive.read_bytes())
        (self.package / "pg_trickle.control").write_text(f"default_version = '{api.cargo_version()}'\n")
        for edge in (api.REPO_ROOT / "sql").glob("pg_trickle--*--*.sql"):
            shutil.copyfile(edge, self.package / edge.name)

    def test_stages_verified_archive(self):
        stage_package_sql.stage(self.package, check_only=True)
        self.assertNotEqual(self.generated.read_bytes(), self.archive.read_bytes())
        stage_package_sql.stage(self.package)
        self.assertEqual(self.generated.read_bytes(), self.archive.read_bytes())

    def test_unclassified_export_fails_before_copy(self):
        with self.generated.open("a") as file:
            file.write("\nCREATE FUNCTION pgtrickle.deferred(name text) RETURNS text LANGUAGE SQL AS 'SELECT $1';\n")
        before = self.generated.read_bytes()
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "SQL API drift"):
            stage_package_sql.stage(self.package)
        self.assertEqual(self.generated.read_bytes(), before)

    def test_rejects_extra_edge_and_altered_guard(self):
        future = self.package / "pg_trickle--99.0.0--99.1.0.sql"
        future.touch()
        with self.assertRaisesRegex(ValueError, "unexpected or missing"):
            stage_package_sql.stage(self.package)
        future.unlink()
        guard = self.package / "pg_trickle--0.106.0--0.106.1.sql"
        guard.write_text("-- no guard\n")
        with self.assertRaisesRegex(ValueError, "migration differs"):
            stage_package_sql.stage(self.package)
        guard.unlink()
        with self.assertRaisesRegex(ValueError, "unexpected or missing"):
            stage_package_sql.stage(self.package)

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from scripts import run_timescaledb_upgrade_orders as upgrade_orders


class TimescaleDBUpgradeOrderTests(unittest.TestCase):
    def test_both_extension_upgrade_orders_are_declared(self) -> None:
        self.assertEqual(
            upgrade_orders.UPGRADE_ORDERS,
            {
                "timescaledb-first": ("timescaledb", "pg_trickle"),
                "pg-trickle-first": ("pg_trickle", "timescaledb"),
            },
        )

    def test_candidate_version_comes_from_packaged_control_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            control = Path(directory) / "usr/share/postgresql/18/extension/pg_trickle.control"
            control.parent.mkdir(parents=True)
            control.write_text("default_version = '0.111.0'\n", encoding="utf-8")

            self.assertEqual(upgrade_orders._candidate_version(Path(directory)), "0.111.0")

    def test_candidate_version_rejects_missing_default(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            control = Path(directory) / "usr/share/postgresql/18/extension/pg_trickle.control"
            control.parent.mkdir(parents=True)
            control.write_text("comment = 'missing version'\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "cannot read candidate pg_trickle version"):
                upgrade_orders._candidate_version(Path(directory))

    def test_prepare_database_installs_staged_historical_package(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            historical_package_dir = Path(directory)
            qualification = object.__new__(upgrade_orders.QualificationRun)

            def sql(statement: str) -> str:
                if "extname = 'timescaledb'" in statement:
                    return "2.31.2"
                if "extname = 'pg_trickle'" in statement:
                    return "0.110.0"
                if "SELECT format('%I.%I'" in statement:
                    return "chunk_schema.chunk_name"
                if "compression_status = 'Compressed'" in statement:
                    return "1"
                return ""

            qualification.sql = Mock(side_effect=sql)
            qualification.install_historical_pg_trickle = Mock()
            qualification.assert_exact = Mock()
            qualification.refresh = Mock(return_value="DIFFERENTIAL|COMPLETED")
            qualification.state = Mock(return_value={"frontier_count": 2, "pending_buffer_rows": 1})

            qualification.prepare_database(historical_package_dir)

            qualification.install_historical_pg_trickle.assert_called_once_with(historical_package_dir)


if __name__ == "__main__":
    unittest.main()

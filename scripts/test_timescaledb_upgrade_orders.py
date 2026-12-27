from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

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


if __name__ == "__main__":
    unittest.main()

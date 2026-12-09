import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import catalog_manifest


class CatalogManifestTests(unittest.TestCase):
    def test_build_manifest_interpolates_all_acl_queries_and_normalizes_owner(self) -> None:
        captured_queries: list[str] = []

        def fake_run(psql: str, database: str | None, query: str) -> list[dict]:
            captured_queries.append(query)
            if "pg_catalog.pg_extension ext" in query and "extowner" in query:
                return [{"owner": "postgres"}]
            return []

        with patch.object(catalog_manifest, "run_psql_json_rows", side_effect=fake_run):
            manifest = catalog_manifest.build_manifest("psql", "db")

        self.assertIn("routines", manifest)
        self.assertTrue(len(captured_queries) >= 10)
        for query in captured_queries:
            self.assertNotIn("{ACL_ENTRY_SQL}", query)

    def test_parity_allows_base_table_ordinal_drift_but_rejects_view_and_routine_drift(self) -> None:
        fresh = {
            "relations": {
                "pgtrickle.pgt_stream_tables": {"relkind": "r"},
                "pgtrickle.stream_tables_info": {"relkind": "v"},
            },
            "columns": {
                "pgtrickle.pgt_stream_tables": {
                    "recovery_generation": {"ordinal": 18, "type": "bigint"},
                },
                "pgtrickle.stream_tables_info": {
                    "recovery_generation": {"ordinal": 80, "type": "bigint"},
                },
            },
            "routines": {
                "pgtrickle._centroid_initialization_sql(query text)": {
                    "is_strict": True,
                },
                "pgtrickle.start_shadow_full_refresh(name text)": {
                    "is_strict": True,
                },
            },
        }
        upgraded = {
            "relations": fresh["relations"],
            "columns": {
                "pgtrickle.pgt_stream_tables": {
                    "recovery_generation": {"ordinal": 77, "type": "bigint"},
                },
                "pgtrickle.stream_tables_info": {
                    "recovery_generation": {"ordinal": 81, "type": "bigint"},
                },
            },
            "routines": {
                "pgtrickle._centroid_initialization_sql(query text)": {
                    "is_strict": False,
                },
            },
        }

        diff = catalog_manifest.filter_parity_diff(
            fresh,
            upgraded,
            allow_table_ordinal_drift=True,
        )
        # Base table ordinal drift was filtered out:
        changed_paths = {entry["path"] for entry in diff["changed"]}
        self.assertNotIn("$.columns.pgtrickle.pgt_stream_tables.recovery_generation.ordinal", changed_paths)
        # View ordinal drift and routine strictness/missing routine MUST remain:
        self.assertIn("$.columns.pgtrickle.stream_tables_info.recovery_generation.ordinal", changed_paths)
        self.assertIn("$.routines.pgtrickle._centroid_initialization_sql(query text).is_strict", changed_paths)
        self.assertIn("$.routines.pgtrickle.start_shadow_full_refresh(name text)", diff["left_only"])

    def test_cli_parity_exits_nonzero_on_unapproved_diff(self) -> None:
        fresh = {"routines": {"pgtrickle.shadow_build_status()": {"kind": "f"}}}
        upgraded = {"routines": {}}
        with tempfile.TemporaryDirectory() as tmpdir:
            fresh_path = Path(tmpdir) / "fresh.json"
            upgraded_path = Path(tmpdir) / "upgraded.json"
            fresh_path.write_text(json.dumps(fresh), encoding="utf-8")
            upgraded_path.write_text(json.dumps(upgraded), encoding="utf-8")

            with patch("sys.argv", ["catalog_manifest.py", "parity", str(fresh_path), str(upgraded_path)]):
                self.assertEqual(catalog_manifest.main(), 1)

            with patch(
                "sys.argv",
                [
                    "catalog_manifest.py",
                    "parity",
                    str(fresh_path),
                    str(upgraded_path),
                    "--allow-path",
                    "$.routines.pgtrickle.shadow_build_status()",
                ],
            ):
                self.assertEqual(catalog_manifest.main(), 0)


if __name__ == "__main__":
    unittest.main()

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
        routine_queries = [q for q in captured_queries if "FROM pg_catalog.pg_proc" in q]
        self.assertEqual(len(routine_queries), 1)
        for expected_field in (
            "'library'",
            "'symbol'",
            "'body_sha256'",
            "'source'",
            "'aggregate'",
            "pg_catalog.pg_aggregate",
        ):
            self.assertIn(expected_field, routine_queries[0])
        constraint_queries = [q for q in captured_queries if "FROM pg_catalog.pg_constraint" in q]
        self.assertEqual(len(constraint_queries), 1)
        self.assertIn("NOT\\s+VALID$", constraint_queries[0])

    def test_parity_checks_routine_implementations_and_narrow_constraint_exceptions(self) -> None:
        fresh = {
            "routines": {
                "pgtrickle.refresh_stream_table_concurrent(text)": {
                    "library": None,
                    "symbol": None,
                    "body_sha256": "aaa",
                    "source": "BEGIN RETURN; END;",
                    "aggregate": None,
                },
                "pgtrickle.start_shadow_full_refresh(text)": {
                    "library": "pg_trickle",
                    "symbol": "start_shadow_full_refresh_wrapper",
                    "body_sha256": None,
                    "source": None,
                    "aggregate": None,
                },
                "pgtrickle._centroid_delta(real[], smallint)": {
                    "library": None,
                    "symbol": None,
                    "body_sha256": None,
                    "source": None,
                    "aggregate": {"transfn": "pgtrickle._centroid_delta_step(double precision[],real[],smallint)", "initcond": "{}"},
                },
            },
            "constraints": {
                "pgtrickle.pgt_distance_subscriptions": {
                    "pgt_distance_subscriptions_op_check": {
                        "definition": "CHECK (op = ANY (ARRAY['<->'::text]))",
                        "is_validated": True,
                    },
                    "pgt_distance_subscriptions_threshold_check": {
                        "definition": "CHECK (threshold <> 'NaN'::double precision)",
                        "is_validated": True,
                    },
                }
            },
        }
        upgraded = {
            "routines": {
                "pgtrickle.refresh_stream_table_concurrent(text)": {
                    "library": None,
                    "symbol": None,
                    "body_sha256": "bbb",
                    "source": "BEGIN PERFORM 1; END;",
                    "aggregate": None,
                },
                "pgtrickle.start_shadow_full_refresh(text)": {
                    "library": "pg_trickle_other",
                    "symbol": "wrong_wrapper",
                    "body_sha256": None,
                    "source": None,
                    "aggregate": None,
                },
                "pgtrickle._centroid_delta(real[], smallint)": {
                    "library": None,
                    "symbol": None,
                    "body_sha256": None,
                    "source": None,
                    "aggregate": {"transfn": "pgtrickle._centroid_delta_other(double precision[],real[],smallint)", "initcond": "{}"},
                },
            },
            "constraints": {
                "pgtrickle.pgt_distance_subscriptions": {
                    "pgt_distance_subscriptions_op_check": {
                        "definition": "CHECK (op = ANY (ARRAY['<->'::text]))",
                        "is_validated": False,
                    },
                    "pgt_distance_subscriptions_threshold_check": {
                        "definition": "CHECK (threshold > 0.0)",
                        "is_validated": False,
                    },
                }
            },
        }
        diff = catalog_manifest.filter_parity_diff(
            fresh,
            upgraded,
            allowed_paths=[
                "$.constraints.pgtrickle.pgt_distance_subscriptions.pgt_distance_subscriptions_op_check.is_validated",
                "$.constraints.pgtrickle.pgt_distance_subscriptions.pgt_distance_subscriptions_threshold_check.is_validated",
            ],
        )
        changed_paths = {entry["path"] for entry in diff["changed"]}
        self.assertNotIn(
            "$.constraints.pgtrickle.pgt_distance_subscriptions.pgt_distance_subscriptions_op_check.is_validated",
            changed_paths,
        )
        self.assertIn(
            "$.constraints.pgtrickle.pgt_distance_subscriptions.pgt_distance_subscriptions_threshold_check.definition",
            changed_paths,
        )
        self.assertIn("$.routines.pgtrickle.refresh_stream_table_concurrent(text).source", changed_paths)
        self.assertIn("$.routines.pgtrickle.start_shadow_full_refresh(text).library", changed_paths)
        self.assertIn("$.routines.pgtrickle.start_shadow_full_refresh(text).symbol", changed_paths)
        self.assertIn("$.routines.pgtrickle._centroid_delta(real[], smallint).aggregate.transfn", changed_paths)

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

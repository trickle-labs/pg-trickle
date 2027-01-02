from __future__ import annotations

import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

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

    def test_timescaledb_upgrade_paths_cover_direct_and_chained_edges(self) -> None:
        self.assertEqual(
            upgrade_orders.UPGRADE_PATHS,
            {
                "direct-2.31.2-to-2.32.1": ("2.32.1",),
                "direct-2.31.2-to-2.32.3": ("2.32.3",),
                "chained-2.31.2-through-2.32.1-to-2.32.3": ("2.32.1", "2.32.3"),
            },
        )

    def test_persisted_aggregate_and_gapfill_functions_resolve_to_timescaledb(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "SELECT time_bucket(...)",
            "upgrade_qual, public",
            "",
            "4|true",
            "",
            "SELECT time_bucket_gapfill(...)",
            "upgrade_gap, public",
            "",
            "3|true",
            "",
        ])

        self.assertEqual(
            qualification.assert_persisted_function_identity(),
            "upgrade_qual.fast=4|true;upgrade_gap.full=3|true",
        )
        create_view = qualification.sql.call_args_list[2].args[0]
        self.assertIn("CREATE VIEW upgrade_qual.function_identity_check", create_view)
        self.assertIn("set_config('search_path', 'upgrade_qual, public', true)", create_view)
        gapfill_view = qualification.sql.call_args_list[7].args[0]
        self.assertIn("CREATE VIEW upgrade_gap.function_identity_check", gapfill_view)
        self.assertIn("time_bucket_gapfill", qualification.sql.call_args_list[8].args[0])
        self.assertIn("locf", qualification.sql.call_args_list[8].args[0])
        self.assertIn("interpolate", qualification.sql.call_args_list[8].args[0])

    def test_auto_full_only_refresh_accepts_full_or_protected_reinitialization(self) -> None:
        for action in (
            "FULL|COMPLETED|FULL|false|NULL|AUTO|FULL|AUTO",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|AUTO|FULL|AUTO",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|AUTO|FULL|FULL",
        ):
            qualification = object.__new__(upgrade_orders.QualificationRun)
            qualification.sql = Mock(side_effect=["", action])
            qualification.assert_exact = Mock()

            self.assertEqual(
                qualification.refresh("upgrade_gap.full", expected=("FULL", "REINITIALIZE")),
                action,
            )
            qualification.assert_exact.assert_called_once_with("upgrade_gap.full")

        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=["", "DIFFERENTIAL|COMPLETED|merge|false|NULL|AUTO|FULL|AUTO"])
        qualification.assert_exact = Mock()
        with self.assertRaisesRegex(ValueError, "unexpected refresh evidence"):
            qualification.refresh("upgrade_gap.full", expected=("FULL", "REINITIALIZE"))

        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=["", "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|AUTO|FULL|DIFFERENTIAL"])
        qualification.assert_exact = Mock()
        with self.assertRaisesRegex(ValueError, "unexpected refresh evidence"):
            qualification.refresh("upgrade_gap.full", expected=("FULL", "REINITIALIZE"))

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

    def test_candidate_upgrade_does_not_manually_rebuild_cdc(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=["", "0.112.0", "0.112.0"])

        qualification.upgrade_pg_trickle("0.112.0")

        statements = [call.args[0] for call in qualification.sql.call_args_list]
        self.assertEqual(
            statements,
            [
                "ALTER EXTENSION pg_trickle UPDATE TO '0.112.0'",
                "SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'",
                "SELECT pgtrickle.version()",
            ],
        )
        self.assertFalse(any("rebuild_cdc_triggers" in statement for statement in statements))

    def test_pending_cdc_identities_are_scoped_to_consumer_frontier(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=["19730", "s_h", "42|I|100|0/20|abcd"])

        identities = qualification.pending_cdc_identities("slow")

        self.assertEqual(identities, "42|I|100|0/20|abcd")
        query = qualification.sql.call_args_list[2].args[0]
        self.assertIn("c.change_id", query)
        self.assertIn("c.source_xid::text", query)
        self.assertIn("c.lsn::text", query)
        self.assertIn("encode(c.__pgt_row_id, 'hex')", query)
        self.assertIn("'19730'->>'lsn'", query)
        self.assertIn("pgt_name = 'slow'", query)
        self.assertNotIn("capture_relid", query)

    def test_capture_inventory_requires_expected_function_identity(self) -> None:
        inventory = (
            "16384|pg_trickle_cdc_s_h|17100|pgtrickle_changes|pg_trickle_cdc_fn_s_h|O|29;"
            "16384|pg_trickle_cdc_truncate_s_h|17101|pgtrickle_changes|pg_trickle_cdc_truncate_fn_s_h|O|32"
        )

        self.assertEqual(
            upgrade_orders._validate_capture_inventory("s_h", "16384", {"16384"}, inventory),
            inventory,
        )
        with self.assertRaisesRegex(ValueError, "unexpected CDC trigger/function identity"):
            upgrade_orders._validate_capture_inventory(
                "s_h",
                "16384",
                {"16384"},
                inventory.replace("|O|29", "|R|29"),
            )
        with self.assertRaisesRegex(ValueError, "unexpected CDC trigger/function identity"):
            upgrade_orders._validate_capture_inventory(
                "s_h",
                "16384",
                {"16384"},
                inventory.replace("pgtrickle_changes|pg_trickle_cdc_fn_s_h", "public|spoofed_fn"),
            )
        with self.assertRaisesRegex(ValueError, "unexpected hypertable DML CDC trigger shape"):
            upgrade_orders._validate_capture_inventory(
                "s_h",
                "16384",
                {"16384"},
                inventory.replace("|O|29", "|O|4"),
            )

    def test_logical_member_snapshot_requires_chunk_oids_and_filenodes(self) -> None:
        members = (
            "16385|_timescaledb_internal|_hyper_1_1_chunk|20001|2026-01-01|2026-02-01|Compressed;"
            "16386|_timescaledb_internal|_hyper_1_2_chunk|20002|2026-02-01|2026-03-01|Uncompressed"
        )
        self.assertEqual(
            upgrade_orders._logical_member_oids(members, "16384"),
            {"16384", "16385", "16386"},
        )
        with self.assertRaisesRegex(ValueError, "identity or filenode"):
            upgrade_orders._logical_member_oids(members.replace("|20002|", "|NULL|"), "16384")

    def test_capture_inventory_requires_dml_and_truncate_triggers(self) -> None:
        dml_only = "16384|pg_trickle_cdc_s_h|17100|pgtrickle_changes|pg_trickle_cdc_fn_s_h|O|29"
        with self.assertRaisesRegex(ValueError, "root TRUNCATE capture trigger"):
            upgrade_orders._validate_capture_inventory("s_h", "16384", {"16384"}, dml_only)

    def test_capture_inventory_requires_dml_trigger_for_every_member(self) -> None:
        inventory = (
            "16384|pg_trickle_cdc_s_h|17100|pgtrickle_changes|pg_trickle_cdc_fn_s_h|O|29;"
            "16384|pg_trickle_cdc_truncate_s_h|17101|pgtrickle_changes|pg_trickle_cdc_truncate_fn_s_h|O|32"
        )
        with self.assertRaisesRegex(ValueError, "does not cover every logical source member"):
            upgrade_orders._validate_capture_inventory("s_h", "16384", {"16384", "16385"}, inventory)

    def test_prepare_database_installs_staged_historical_package(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            historical_package_dir = Path(directory)
            qualification = object.__new__(upgrade_orders.QualificationRun)

            def sql(statement: str) -> str:
                if "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'" in statement:
                    return "2.31.2"
                if "SELECT extversion FROM pg_extension WHERE extname = 'pg_trickle'" in statement:
                    return "0.110.0"
                if "SELECT format('%I.%I'" in statement:
                    return "chunk_schema.chunk_name"
                if "AND is_compressed" in statement:
                    return "1"
                if "SELECT defining_query" in statement:
                    return upgrade_orders.GAPFILL_QUERY if "pgt_name = 'full'" in statement else upgrade_orders.AGGREGATE_QUERY
                if "SELECT defining_search_path" in statement:
                    return "upgrade_gap, public" if "pgt_name = 'full'" in statement else "upgrade_qual, public"
                if "count(DISTINCT p.proname)" in statement:
                    return "3|true" if "time_bucket_gapfill" in statement else "4|true"
                return ""

            qualification.sql = Mock(side_effect=sql)
            qualification.install_historical_pg_trickle = Mock()
            qualification.assert_exact = Mock()
            qualification.refresh = Mock(return_value="DIFFERENTIAL|COMPLETED")
            qualification.state = Mock(return_value={
                "frontier_count": 2,
                "pending_buffer_rows": 1,
                "capture_relid_type": "missing",
            })

            qualification.prepare_database(historical_package_dir)

            qualification.install_historical_pg_trickle.assert_called_once_with(historical_package_dir)

    def test_historical_package_cleanup_runs_as_root(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            package_dir = Path(directory)
            (package_dir / "lib").mkdir()
            (package_dir / "lib/pg_trickle.so").touch()
            (package_dir / "extension").mkdir()
            (package_dir / "extension/pg_trickle.control").touch()
            qualification = object.__new__(upgrade_orders.QualificationRun)
            qualification.container = "upgrade-test"
            qualification.sql = Mock()
            qualification.run = Mock()
            qualification.wait_ready = Mock()

            qualification.install_historical_pg_trickle(package_dir)

            qualification.run.assert_any_call([
                "docker", "exec", "--user", "root", "upgrade-test", "sh", "-c",
                "rm -f /usr/share/postgresql/18/extension/pg_trickle*",
            ])

    def test_wait_ready_requires_three_probes_from_one_postmaster(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.container = "upgrade-test"
        qualification.log = StringIO()
        qualification.commands = []
        results = iter([
            (0, ""), (1, ""),
            (0, ""), (0, "2026-12-28 01:00:00+00"),
            (0, ""), (0, "2026-12-28 01:01:00+00"),
            (0, ""), (0, "2026-12-28 01:01:00+00"),
            (0, ""), (0, "2026-12-28 01:01:00+00"),
        ])

        def run(argv: list[str], *, check: bool = True) -> str:
            exit_code, output = next(results)
            qualification.commands.append({"argv": argv, "exit_code": exit_code})
            return output

        qualification.run = run
        with patch.object(upgrade_orders.time, "sleep") as sleep:
            qualification.wait_ready()

        self.assertEqual(len(qualification.commands), 10)
        self.assertEqual(qualification.commands[1]["argv"][-1], "SELECT pg_postmaster_start_time()")
        self.assertEqual(sleep.call_count, 4)

    def test_exact_oracle_compares_only_stream_table_output_columns(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(return_value="t")

        qualification.assert_exact("upgrade_qual.fast")

        statement = qualification.sql.call_args.args[0]
        self.assertIn("SELECT bucket, label, samples, total, lo, hi, opening, closing, bins FROM upgrade_qual.fast", statement)
        self.assertNotIn("SELECT * FROM upgrade_qual.fast", statement)

    def test_state_counts_all_non_sentinel_buffer_actions_as_pending(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        action_rows = ["S", "U"]
        qualification.sql = Mock(side_effect=[
            "fast-state;slow-state",
            "fast|false;slow|false",
            "2",
            "2",
            "19730|s_h",
            str(sum(action != "S" for action in action_rows)),
            "missing",
            "19739|_timescaledb_internal|_hyper_1_1_chunk|19765|start|end|true;"
            "19749|_timescaledb_internal|_hyper_1_2_chunk|19749|start|end|false",
            "19730|pg_trickle_cdc_s_h|19804|pgtrickle_changes|pg_trickle_cdc_fn_s_h|O|29;"
            "19730|pg_trickle_cdc_truncate_s_h|19808|pgtrickle_changes|pg_trickle_cdc_truncate_fn_s_h|O|32;"
            "19739|pg_trickle_cdc_s_h|19804|pgtrickle_changes|pg_trickle_cdc_fn_s_h|O|29;"
            "19749|pg_trickle_cdc_s_h|19804|pgtrickle_changes|pg_trickle_cdc_fn_s_h|O|29",
            "18.7 (Debian)",
        ])

        state = qualification.state()

        self.assertEqual(state["pending_buffer_rows"], 1)
        self.assertEqual(state["capture_relid_type"], "missing")
        self.assertIsNone(state["legacy_null_capture_rows"])
        self.assertIn("WHERE action IS DISTINCT FROM 'S'", qualification.sql.call_args_list[5].args[0])

    def test_refresh_history_assertion_qualifies_joined_columns(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "",
            "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
        ])
        qualification.assert_exact = Mock()

        qualification.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")

        statement = qualification.sql.call_args_list[1].args[0]
        self.assertIn("h.action || '|' || h.status || '|' || coalesce(h.merge_strategy_used, 'NULL')", statement)
        self.assertIn("st.requested_refresh_mode || '|' || st.effective_refresh_mode", statement)
        self.assertIn("ORDER BY h.refresh_id DESC", statement)

    def test_refresh_accepts_differential_merge_strategy(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "",
            "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
        ])
        qualification.assert_exact = Mock()

        qualification.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")

    def test_refresh_accepts_aggregate_fast_path(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "",
            "DIFFERENTIAL|COMPLETED|agg_fast_path|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
        ])
        qualification.assert_exact = Mock()

        qualification.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")

    def test_refresh_accepts_intersect_private_state(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "",
            "DIFFERENTIAL|COMPLETED|intersect_private_state|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
        ])
        qualification.assert_exact = Mock()

        qualification.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")

    def test_refresh_accepts_reconciliation_delta(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "",
            "DIFFERENTIAL|COMPLETED|reconciliation_delta|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
        ])
        qualification.assert_exact = Mock()

        qualification.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")

    def test_refresh_accepts_append_only_effective_strategy(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "",
            "DIFFERENTIAL|COMPLETED|APPEND_ONLY|false|NULL|DIFFERENTIAL|APPEND_ONLY|DIFFERENTIAL",
        ])
        qualification.assert_exact = Mock()

        qualification.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")

    def test_refresh_propagated_accepts_append_only_with_matching_effective_mode(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(return_value=(
            "DIFFERENTIAL|COMPLETED|APPEND_ONLY|false|NULL|DIFFERENTIAL|APPEND_ONLY"
        ))
        qualification.assert_exact = Mock()

        evidence = qualification.refresh_propagated("upgrade_qual.downstream")

        self.assertIn("|APPEND_ONLY|", evidence)

    def test_refresh_propagated_rejects_unknown_or_inconsistent_strategy(self) -> None:
        invalid_evidence = [
            "DIFFERENTIAL|COMPLETED|NULL|false|NULL|DIFFERENTIAL|DIFFERENTIAL",
            "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|APPEND_ONLY",
            "DIFFERENTIAL|COMPLETED|APPEND_ONLY|false|NULL|DIFFERENTIAL|DIFFERENTIAL",
        ]
        for evidence in invalid_evidence:
            with self.subTest(evidence=evidence):
                qualification = object.__new__(upgrade_orders.QualificationRun)
                qualification.sql = Mock(return_value=evidence)
                qualification.assert_exact = Mock()

                with self.assertRaisesRegex(ValueError, "unexpected downstream refresh evidence"):
                    qualification.refresh_propagated("upgrade_qual.downstream")

    def test_refresh_requires_full_action_for_auto_gapfill(self) -> None:
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock(side_effect=[
            "",
            "FULL|COMPLETED|FULL|false|NULL|AUTO|FULL|FULL",
        ])
        qualification.assert_exact = Mock()

        qualification.refresh("upgrade_gap.full", expected="FULL")

    def test_refresh_rejects_wrong_effective_strategy_or_mode(self) -> None:
        invalid_evidence = {
            "full strategy": "DIFFERENTIAL|COMPLETED|FULL|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "top-k strategy": "DIFFERENTIAL|COMPLETED|TOP_K|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "unknown strategy": "DIFFERENTIAL|COMPLETED|mystery|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "generic mode is not a strategy": "DIFFERENTIAL|COMPLETED|DIFFERENTIAL|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "missing strategy": "DIFFERENTIAL|COMPLETED|NULL|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "append-only effective mode mismatch": "DIFFERENTIAL|COMPLETED|APPEND_ONLY|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "differential strategy with append-only mode": "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|APPEND_ONLY|DIFFERENTIAL",
            "full fallback": "DIFFERENTIAL|COMPLETED|merge|true|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "reason": "DIFFERENTIAL|COMPLETED|merge|false|SCHEMA_CHANGED|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "requested mode": "DIFFERENTIAL|COMPLETED|merge|false|NULL|FULL|DIFFERENTIAL|DIFFERENTIAL",
            "effective mode": "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|FULL|DIFFERENTIAL",
            "current mode": "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|FULL",
            "status": "DIFFERENTIAL|FAILED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
        }
        for label, evidence in invalid_evidence.items():
            with self.subTest(label=label):
                qualification = object.__new__(upgrade_orders.QualificationRun)
                qualification.sql = Mock(side_effect=["", evidence])
                qualification.assert_exact = Mock()

                with self.assertRaisesRegex(ValueError, "unexpected refresh evidence"):
                    qualification.refresh("upgrade_qual.fast", expected="DIFFERENTIAL")

    def test_catch_up_reinitializes_consumers_at_refresh_boundary_and_preserves_gapfill_frontier(self) -> None:
        before = {
            "consumer_reinit_state": "fast|true;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-frontier;slow|2|19817|slow-query|ACTIVE|slow-frontier",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 3,
            "capture_relid_type": "missing",
        }
        after_fast_reinit = {
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|caught-up;slow|2|19817|slow-query|ACTIVE|slow-frontier",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 3,
            "capture_relid_type": "oid",
            "legacy_null_capture_rows": 1,
            "source_discontinuity_markers": 1,
        }
        after_slow_reinit = {
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|caught-up;slow|2|19817|slow-query|ACTIVE|slow-caught-up",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 2,
        }
        after_catch_up = {
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-baseline;slow|2|19817|slow-query|ACTIVE|slow-baseline",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 0,
        }
        gap_before = {"status": "ACTIVE", "needs_reinit": "false", "frontier": "gap-before"}
        gap_after = {"status": "ACTIVE", "needs_reinit": "false", "frontier": "gap-after"}
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock()
        qualification.state = Mock(side_effect=[before, after_fast_reinit, after_slow_reinit, after_catch_up])
        qualification.pending_cdc_identities = Mock(return_value="101|I|42|0/10|abcd")
        qualification.gap_state = Mock(side_effect=[gap_before, gap_before, gap_after])
        qualification.refresh = Mock(side_effect=[
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|AUTO|FULL|AUTO",
            "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "FULL|COMPLETED|FULL|false|NULL|AUTO|FULL|AUTO",
        ])
        qualification.refresh_propagated = Mock(return_value="DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL")

        evidence = qualification.catch_up_and_verify()

        self.assertEqual(
            [call.args[0] for call in qualification.sql.call_args_list[:2]],
            [
                "SELECT pgtrickle.pause_scheduler(ARRAY['upgrade_qual.fast', 'upgrade_qual.slow', 'upgrade_gap.full', 'upgrade_down.consumer'])",
                "SELECT pgtrickle.resume_all()",
            ],
        )
        self.assertEqual(evidence["consumer_recovery_order"], ["fast", "slow"])
        self.assertEqual(evidence["after_first_reinit"], after_fast_reinit)
        self.assertEqual(evidence["after_second_reinit"], after_slow_reinit)
        self.assertEqual(
            evidence["peer_cdc_identities_before_first_recovery"],
            evidence["peer_cdc_identities_after_first_recovery"],
        )
        self.assertEqual(evidence["after_catch_up"]["frontier_count"], 2)
        self.assertEqual(
            evidence["refreshes"]["upgrade_qual.fast"],
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
        )
        self.assertEqual(
            evidence["refreshes"]["upgrade_qual.slow"],
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
        )
        self.assertEqual(evidence["refreshes"]["upgrade_gap.full"],
                         "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|AUTO|FULL|AUTO")
        self.assertEqual(
            [call.kwargs["expected"] for call in qualification.refresh.call_args_list],
            ["REINITIALIZE", "REINITIALIZE", ("FULL", "REINITIALIZE"), "DIFFERENTIAL", "DIFFERENTIAL", "FULL"],
        )

    def test_catch_up_can_reinitialize_lagging_consumer_first(self) -> None:
        before = {
            "consumer_reinit_state": "fast|true;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-frontier;slow|2|19817|slow-query|ACTIVE|slow-frontier",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 3,
            "capture_relid_type": "missing",
        }
        after_first_reinit = {
            **before,
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-frontier;slow|2|19817|slow-query|ACTIVE|slow-caught-up",
            "capture_relid_type": "oid",
            "legacy_null_capture_rows": 1,
            "source_discontinuity_markers": 1,
        }
        after_second_reinit = {
            **after_first_reinit,
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-caught-up;slow|2|19817|slow-query|ACTIVE|slow-caught-up",
        }
        after_catch_up = {
            **after_second_reinit,
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-baseline;slow|2|19817|slow-query|ACTIVE|slow-baseline",
            "pending_buffer_rows": 0,
        }
        gap_before = {"status": "ACTIVE", "needs_reinit": "false", "frontier": "gap-before"}
        gap_after = {"status": "ACTIVE", "needs_reinit": "false", "frontier": "gap-after"}
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock()
        qualification.state = Mock(
            side_effect=[before, after_first_reinit, after_second_reinit, after_catch_up]
        )
        qualification.pending_cdc_identities = Mock(return_value="101|I|42|0/10|abcd")
        qualification.gap_state = Mock(side_effect=[gap_before, gap_before, gap_after])
        qualification.refresh = Mock(side_effect=[
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|AUTO|FULL|AUTO",
            "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL|DIFFERENTIAL",
            "FULL|COMPLETED|FULL|false|NULL|AUTO|FULL|AUTO",
        ])
        qualification.refresh_propagated = Mock(
            return_value="DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL"
        )

        evidence = qualification.catch_up_and_verify("slow")

        self.assertEqual(evidence["consumer_recovery_order"], ["slow", "fast"])
        self.assertEqual(evidence["after_first_reinit"], after_first_reinit)
        self.assertEqual(evidence["after_second_reinit"], after_second_reinit)
        self.assertEqual(
            [call.args[0] for call in qualification.refresh.call_args_list[:2]],
            ["upgrade_qual.slow", "upgrade_qual.fast"],
        )
        self.assertEqual(
            evidence["peer_cdc_identities_before_first_recovery"],
            evidence["peer_cdc_identities_after_first_recovery"],
        )

    def test_catch_up_rejects_rollup_reinit_that_discards_slow_consumer_state(self) -> None:
        before = {
            "consumer_reinit_state": "fast|true;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-frontier;slow|2|19817|slow-query|ACTIVE|slow-frontier",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 3,
            "capture_relid_type": "missing",
        }
        unsafe_after_fast_reinit = {
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|caught-up;slow|2|19817|slow-query|ACTIVE|caught-up",
            "frontier_count": 1,
            "frontier_nonnull_count": 1,
            "pending_buffer_rows": 0,
            "capture_relid_type": "oid",
            "legacy_null_capture_rows": 1,
            "source_discontinuity_markers": 1,
        }
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock()
        qualification.state = Mock(side_effect=[before, unsafe_after_fast_reinit])
        qualification.pending_cdc_identities = Mock(return_value="101|I|42|0/10|abcd")
        qualification.gap_state = Mock(
            return_value={"status": "ACTIVE", "needs_reinit": "true", "frontier": "gap-before"}
        )
        qualification.refresh = Mock(return_value="REINITIALIZE|COMPLETED")

        with self.assertRaisesRegex(ValueError, "did not preserve slow's frontier"):
            qualification.catch_up_and_verify()

        qualification.refresh.assert_called_once_with("upgrade_qual.fast", expected="REINITIALIZE")

    def test_catch_up_rejects_missing_consumer_frontier(self) -> None:
        before = {
            "consumer_reinit_state": "fast|true;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|fast-frontier;slow|2|19817|slow-query|ACTIVE|slow-frontier",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 3,
            "capture_relid_type": "missing",
        }
        after_fast_reinit = {
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|caught-up;slow|2|19817|slow-query|ACTIVE|slow-frontier",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 3,
            "capture_relid_type": "oid",
            "legacy_null_capture_rows": 1,
            "source_discontinuity_markers": 1,
        }
        after_slow_reinit = {
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|caught-up;slow|2|19817|slow-query|ACTIVE|slow-caught-up",
            "frontier_count": 2,
            "frontier_nonnull_count": 2,
            "pending_buffer_rows": 2,
        }
        missing_frontier_after_catch_up = {
            "consumer_reinit_state": "fast|false;slow|false",
            "consumer_state": "fast|1|19774|fast-query|ACTIVE|NULL;slow|2|19817|slow-query|ACTIVE|caught-up",
            "frontier_count": 1,
            "frontier_nonnull_count": 1,
            "pending_buffer_rows": 0,
        }
        qualification = object.__new__(upgrade_orders.QualificationRun)
        qualification.sql = Mock()
        qualification.state = Mock(side_effect=[
            before,
            after_fast_reinit,
            after_slow_reinit,
            missing_frontier_after_catch_up,
        ])
        qualification.pending_cdc_identities = Mock(return_value="101|I|42|0/10|abcd")
        qualification.gap_state = Mock(side_effect=[
            {"status": "ACTIVE", "needs_reinit": "true", "frontier": "gap-before"},
            {"status": "ACTIVE", "needs_reinit": "true", "frontier": "gap-before"},
            {"status": "ACTIVE", "needs_reinit": "false", "frontier": "gap-after"},
        ])
        qualification.refresh = Mock(side_effect=[
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|DIFFERENTIAL|FULL|DIFFERENTIAL",
            "REINITIALIZE|COMPLETED|FULL|false|SCHEMA_CHANGED|AUTO|FULL|AUTO",
        ])
        qualification.refresh_propagated = Mock(return_value="DIFFERENTIAL|COMPLETED|merge|false|NULL|DIFFERENTIAL|DIFFERENTIAL")

        with self.assertRaisesRegex(ValueError, "did not safely promote all frontiers"):
            qualification.catch_up_and_verify()

        self.assertEqual(
            [call.kwargs["expected"] for call in qualification.refresh.call_args_list],
            ["REINITIALIZE", "REINITIALIZE", ("FULL", "REINITIALIZE")],
        )


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Regression coverage for feature-gated SQL test hooks in public API docs."""

import tempfile
import unittest
from pathlib import Path

import check_pg_extern_docs
import gen_catalogs
import gen_sql_reference


TEST_ONLY_FUNCTION = "e2e_catch_security_context_error"
PHASE0_TEST_FUNCTIONS = {
    "_phase0_bgw_start",
    "_phase0_bgw_release_discovery",
    "_phase0_bgw_release_pin",
    "_phase0_bgw_status",
}


class ApiDocFilterTests(unittest.TestCase):
    def test_named_boolean_guc_defaults_are_cataloged(self) -> None:
        source = '''
pub(crate) const TEST_DEFAULT: bool = false;

/// Test setting.
pub static PGS_TEST: GucSetting<bool> = GucSetting::<bool>::new(TEST_DEFAULT);

fn register() {
    GucRegistry::define_bool_guc(
        c"pg_trickle.test",
        c"Test setting",
        c"Test setting",
        &PGS_TEST,
        GucContext::Sighup,
        GucFlags::default(),
    );
}
'''
        with tempfile.TemporaryDirectory(dir=gen_catalogs.REPO_ROOT) as directory:
            config_dir = Path(directory) / "config"
            config_dir.mkdir()
            (config_dir / "test.rs").write_text(source, encoding="utf-8")
            gucs = gen_catalogs.extract_gucs(config_dir)

        self.assertEqual(
            [
                {
                    "static": "PGS_TEST",
                    "name": "pg_trickle.test",
                    "type": "bool",
                    "default": "false",
                    "description": "Test setting.",
                }
            ],
            gucs,
        )

    def test_worker_error_probes_are_not_public_api(self) -> None:
        names = {
            "e2e_rethrow_handled_error",
            "e2e_run_sql_off_thread",
            "e2e_worker_error_recovery",
        }
        source = gen_catalogs.extract_sql_functions(gen_catalogs.SRC_DIR)
        self.assertTrue(names.isdisjoint({f["fn_name"] for f in source}))
        self.assertTrue(names <= gen_sql_reference.KNOWN_INTERNAL)

    def test_deferred_preflight_is_not_in_the_public_catalog(self) -> None:
        function = "would_replace_stream_table_storage"

        exported = dict(check_pg_extern_docs.extract_pg_extern_names(gen_catalogs.SRC_DIR))
        self.assertNotIn(function, exported)
        self.assertIn("create_or_replace_stream_table", exported)
        self.assertNotIn(
            function,
            gen_sql_reference.discover_doc_names(gen_sql_reference.SQL_REF),
        )
        self.assertNotIn(
            function,
            gen_sql_reference.discover_catalog_names(
                gen_sql_reference.SQL_API_CATALOG
            ),
        )

    def test_asan_probe_is_not_cataloged_or_counted_as_public_api(self) -> None:
        source_functions = gen_catalogs.extract_sql_functions(gen_catalogs.SRC_DIR)
        self.assertNotIn(TEST_ONLY_FUNCTION, {f["fn_name"] for f in source_functions})

        discovered = gen_sql_reference.discover_pg_extern_names(gen_sql_reference.SRC_DIR)
        self.assertIn(TEST_ONLY_FUNCTION, discovered)
        self.assertIn(TEST_ONLY_FUNCTION, gen_sql_reference.KNOWN_INTERNAL)

        sql = (
            "CREATE FUNCTION pgtrickle.e2e_catch_security_context_error(text, text) "
            "RETURNS text LANGUAGE c;\n"
            "CREATE FUNCTION pgtrickle.version() RETURNS text LANGUAGE c;\n"
        )
        with tempfile.TemporaryDirectory(dir=gen_catalogs.REPO_ROOT) as directory:
            sql_path = Path(directory) / "pg_trickle.sql"
            sql_path.write_text(sql, encoding="utf-8")
            pgrx_functions = gen_catalogs.extract_sql_functions_from_pgrx_sql(sql_path)

        pgrx_names = {f["fn_name"] for f in pgrx_functions}
        self.assertNotIn(TEST_ONLY_FUNCTION, pgrx_names)
        self.assertIn("version", pgrx_names)


    def test_phase0_hooks_are_not_public_api(self) -> None:
        source_functions = gen_catalogs.extract_sql_functions(gen_catalogs.SRC_DIR)
        source_names = {f["fn_name"] for f in source_functions}
        self.assertTrue(PHASE0_TEST_FUNCTIONS.isdisjoint(source_names))

        discovered = gen_sql_reference.discover_pg_extern_names(gen_sql_reference.SRC_DIR)
        self.assertTrue(PHASE0_TEST_FUNCTIONS <= discovered)
        self.assertTrue(PHASE0_TEST_FUNCTIONS <= gen_sql_reference.KNOWN_INTERNAL)

        sql = (
            "CREATE FUNCTION pgtrickle._phase0_bgw_start(boolean, boolean) "
            "RETURNS jsonb LANGUAGE c;\n"
            "CREATE FUNCTION pgtrickle._phase0_bgw_release_discovery() "
            "RETURNS boolean LANGUAGE c;\n"
            "CREATE FUNCTION pgtrickle._phase0_bgw_release_pin() "
            "RETURNS boolean LANGUAGE c;\n"
            "CREATE FUNCTION pgtrickle._phase0_bgw_status() "
            "RETURNS jsonb LANGUAGE c;\n"
            "CREATE FUNCTION pgtrickle.version() RETURNS text LANGUAGE c;\n"
        )
        with tempfile.TemporaryDirectory(dir=gen_catalogs.REPO_ROOT) as directory:
            sql_path = Path(directory) / "pg_trickle.sql"
            sql_path.write_text(sql, encoding="utf-8")
            pgrx_functions = gen_catalogs.extract_sql_functions_from_pgrx_sql(sql_path)

        self.assertEqual({"version"}, {f["fn_name"] for f in pgrx_functions})


if __name__ == "__main__":
    unittest.main()

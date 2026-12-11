"""Unit tests and negative controls for immutable CI test reporting."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

import ci_test_reports as reports


def _junit_xml(
    suite_name: str,
    cases: list[tuple[str, str, float]],
    *,
    retries: dict[str, int] | None = None,
) -> bytes:
    retries = retries or {}
    root = ET.Element(
        "testsuites",
        {
            "name": "nextest-run",
            "tests": str(len(cases)),
            "failures": str(sum(1 for _, s, _ in cases if s == "failed")),
            "errors": str(sum(1 for _, s, _ in cases if s == "error")),
            "skipped": str(sum(1 for _, s, _ in cases if s == "skipped")),
            "time": f"{sum(t for _, _, t in cases):.3f}",
        },
    )
    suite = ET.SubElement(
        root,
        "testsuite",
        {
            "name": suite_name,
            "tests": str(len(cases)),
            "failures": str(sum(1 for _, s, _ in cases if s == "failed")),
            "errors": str(sum(1 for _, s, _ in cases if s == "error")),
            "skipped": str(sum(1 for _, s, _ in cases if s == "skipped")),
            "time": f"{sum(t for _, _, t in cases):.3f}",
        },
    )
    for name, status, secs in cases:
        tc = ET.SubElement(
            suite,
            "testcase",
            {"name": name, "classname": suite_name, "time": f"{secs:.3f}"},
        )
        for _ in range(retries.get(name, 0)):
            ET.SubElement(tc, "flakyFailure", {"message": "retried"})
        if status == "failed":
            ET.SubElement(tc, "failure", {"message": "assertion failed"})
        elif status == "error":
            ET.SubElement(tc, "error", {"message": "panic"})
        elif status == "skipped":
            ET.SubElement(tc, "skipped")
    return b'<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(root, encoding="utf-8") + b"\n"


def _mock_nextest_cmd(junit_path: Path, xml_bytes: bytes | None, exit_code: int) -> list[str]:
    script = (
        "import pathlib, sys; "
        f"p = pathlib.Path({str(junit_path)!r}); "
        "p.parent.mkdir(parents=True, exist_ok=True); "
    )
    if xml_bytes is not None:
        script += f"p.write_bytes({xml_bytes!r}); "
    script += f"sys.exit({exit_code})"
    return [sys.executable, "-c", script]


class TestReportAccounting(unittest.TestCase):
    def test_multi_invocation_nextest_preserves_all_phases_retries_and_attempts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report_dir = root / "reports"
            shared_junit = root / "target/nextest/ci/junit.xml"
            shared_junit.parent.mkdir(parents=True)
            # Pre-populate stale cached junit.xml to prove init removes it.
            shared_junit.write_bytes(_junit_xml("pg_trickle::stale", [("stale_test", "passed", 0.1)]))

            reports.init_report_dir(
                report_dir,
                commit_sha="deadbeef" * 5,
                run_id="1001",
                run_attempt="1",
                job_name="e2e-sensitive-gate",
                nextest_junit=shared_junit,
                clean=True,
            )
            self.assertFalse(shared_junit.exists())

            # Invocation 1: parallel shard (132 tests simulated with 3 cases incl. 1 flaky retry + 1 skip)
            xml1 = _junit_xml(
                "pg_trickle::e2e_refresh_tests",
                [("test_a", "passed", 0.5), ("test_b", "passed", 1.2), ("test_skip", "skipped", 0.0)],
                retries={"test_b": 1},
            )
            rc1 = reports.run_nextest_invocation(
                report_dir=report_dir,
                label="shard-1-parallel",
                command=_mock_nextest_cmd(shared_junit, xml1, 0),
                nextest_junit=shared_junit,
            )
            self.assertEqual(rc1, 0)

            # Invocation 2: serial phase (2 cases; would previously overwrite parallel junit.xml)
            xml2 = _junit_xml(
                "pg_trickle::e2e_refresh_tests",
                [("test_serial_1", "passed", 0.3), ("test_serial_2", "passed", 0.4)],
            )
            rc2 = reports.run_nextest_invocation(
                report_dir=report_dir,
                label="shard-1-serial",
                command=_mock_nextest_cmd(shared_junit, xml2, 0),
                nextest_junit=shared_junit,
            )
            self.assertEqual(rc2, 0)

            # Invocation 3 & 4: two failure-recovery attempts; attempt 1 fails, attempt 2 passes!
            xml3 = _junit_xml(
                "pg_trickle::e2e_failure_recovery_tests",
                [("test_recover", "failed", 2.0)],
            )
            rc3 = reports.run_nextest_invocation(
                report_dir=report_dir,
                label="failure-recovery-attempt-1",
                command=_mock_nextest_cmd(shared_junit, xml3, 100),
                nextest_junit=shared_junit,
                attempt=1,
            )
            self.assertEqual(rc3, 100)

            xml4 = _junit_xml(
                "pg_trickle::e2e_failure_recovery_tests",
                [("test_recover", "passed", 1.5)],
            )
            rc4 = reports.run_nextest_invocation(
                report_dir=report_dir,
                label="failure-recovery-attempt-2",
                command=_mock_nextest_cmd(shared_junit, xml4, 0),
                nextest_junit=shared_junit,
                attempt=2,
            )
            self.assertEqual(rc4, 0)

            agg_xml = root / "aggregated/junit.xml"
            agg_json = root / "aggregated/summary.json"
            summary = reports.aggregate_reports(
                report_dir,
                output_junit=agg_xml,
                summary_json=agg_json,
                expected_commit="deadbeef" * 5,
                expected_run_id="1001",
                require_labels=["shard-1-parallel", "shard-1-serial", "failure-recovery-attempt-1", "failure-recovery-attempt-2"],
                require_targets=["e2e_refresh_tests", "e2e_failure_recovery_tests"],
                require_cases=["e2e_refresh_tests::test_a", "e2e_refresh_tests::test_serial_1"],
            )
            self.assertEqual(summary["errors"], [])
            # Attempt 2 passing MUST NOT hide attempt 1 failure!
            self.assertEqual(summary["verdict"], "failed")
            self.assertEqual(summary["invocations"], 4)
            self.assertEqual(summary["counts"], {
                "tests": 7, "passed": 5, "failed": 1, "errors": 0, "skipped": 1, "flaky_reruns": 1,
            })
            self.assertEqual(len(summary["failed_cases"]), 1)
            self.assertEqual(summary["failed_cases"][0]["label"], "failure-recovery-attempt-1")
            self.assertEqual(len(summary["retried_cases"]), 1)
            self.assertEqual(summary["retried_cases"][0]["attempts"], ["failed", "passed"])

            # Verify aggregated JUnit XML preserves all 4 suites separately.
            parsed_agg = ET.fromstring(agg_xml.read_bytes())
            self.assertEqual(parsed_agg.attrib["tests"], "7")
            self.assertEqual(parsed_agg.attrib["failures"], "1")
            self.assertEqual(parsed_agg.attrib["skipped"], "1")
            suite_names = [s.attrib["name"] for s in parsed_agg.findall("testsuite")]
            self.assertEqual(len(suite_names), 4)
            self.assertIn("[0001:shard-1-parallel] pg_trickle::e2e_refresh_tests", suite_names)
            self.assertIn("[0003:failure-recovery-attempt-1] pg_trickle::e2e_failure_recovery_tests", suite_names)

    def test_cargo_test_adapter_handles_lib_nocapture_and_summary_mismatch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report_dir = root / "reports"
            reports.init_report_dir(report_dir, commit_sha="abc", run_id="2", job_name="unit-tests")
            script = (
                "print('   Running unittests src/lib.rs (target/debug/deps/pg_trickle-123)');"
                "print('running 4 tests');"
                "print('test mod_a::t1 ... ok');"
                "print('test mod_a::t2 ... log line before outcome');"
                "print('ok');"
                "print('test mod_a::t3 ... ignored, requires feature');"
                "print('test mod_a::t4_panic - should panic ... ok');"
                "print('test result: ok. 3 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.12s');"
            )
            rc = reports.run_cargo_test_invocation(
                report_dir=report_dir,
                label="unit-lib",
                command=[sys.executable, "-c", script],
                default_binary="pg_trickle::lib",
            )
            self.assertEqual(rc, 0)
            summary = reports.aggregate_reports(
                report_dir, output_junit=root / "junit.xml",
                require_cases=["lib::mod_a::t1", "lib::mod_a::t2", "lib::mod_a::t3", "lib::mod_a::t4_panic"],
            )
            self.assertEqual(summary["verdict"], "passed")
            self.assertEqual(summary["counts"], {
                "tests": 4, "passed": 3, "failed": 0, "errors": 0, "skipped": 1, "flaky_reruns": 0,
            })

        with self.assertRaisesRegex(ValueError, "adapter parsed"):
            reports.parse_cargo_test_output(
                "test a ... ok\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"
            )

    def test_aggregate_requires_exact_passed_witness_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report_dir = root / "reports"
            junit = root / "junit.xml"
            reports.init_report_dir(report_dir, commit_sha="sha1", run_id="r1")
            reports.run_nextest_invocation(
                report_dir=report_dir,
                label="phase0-two-bgw",
                command=_mock_nextest_cmd(
                    junit,
                    _junit_xml("pg_trickle::e2e_shadow_primitives_tests", [
                        ("test_a", "passed", 0.1),
                        ("test_b", "skipped", 0.0),
                    ]),
                    0,
                ),
                nextest_junit=junit,
                expected_targets=["e2e_shadow_primitives_tests"],
                expected_cases=["e2e_shadow_primitives_tests::test_a", "e2e_shadow_primitives_tests::test_b"],
            )

            summary = reports.aggregate_reports(
                report_dir,
                output_junit=root / "aggregate.xml",
                expected_invocations=1,
                expected_tests=2,
                require_labels=["phase0-two-bgw"],
                require_targets=["e2e_shadow_primitives_tests"],
                require_cases=["e2e_shadow_primitives_tests::test_a", "e2e_shadow_primitives_tests::test_b"],
                require_passed_cases=["e2e_shadow_primitives_tests::test_a", "e2e_shadow_primitives_tests::test_b"],
            )
            self.assertEqual(summary["verdict"], "failed")
            self.assertIn(
                "required test case did not pass: 'e2e_shadow_primitives_tests::test_b'",
                summary["errors"],
            )

            duplicate = reports.aggregate_reports(
                report_dir,
                output_junit=root / "duplicate.xml",
                expected_invocations=2,
                expected_tests=2,
            )
            self.assertEqual(duplicate["verdict"], "failed")
            self.assertIn("invocation count 1 != expected 2", duplicate["errors"])

    def test_negative_controls_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shared_junit = root / "junit.xml"

            # 1. Missing report / stale pre-existing junit.xml cannot mask a failed run.
            d1 = root / "d1"
            reports.init_report_dir(d1, commit_sha="sha1", run_id="r1")
            shared_junit.write_bytes(_junit_xml("pg_trickle::old", [("old", "passed", 0.1)]))
            rc = reports.run_nextest_invocation(
                report_dir=d1,
                label="aborted",
                command=_mock_nextest_cmd(shared_junit, None, 101),
                nextest_junit=shared_junit,
            )
            self.assertEqual(rc, 101)
            s1 = reports.aggregate_reports(d1, output_junit=root / "o1.xml")
            self.assertEqual(s1["verdict"], "failed")
            self.assertTrue(any("missing_report" in err for err in s1["errors"]))

            # 2. Stale manifest commit/run_id rejected.
            d2 = root / "d2"
            reports.init_report_dir(d2, commit_sha="sha1", run_id="r1")
            reports.run_nextest_invocation(
                report_dir=d2, label="ok",
                command=_mock_nextest_cmd(shared_junit, _junit_xml("pg_trickle::s", [("t1", "passed", 0.1)]), 0),
                nextest_junit=shared_junit,
                invocation_id="fixed-id",
            )
            s2 = reports.aggregate_reports(d2, output_junit=root / "o2.xml", expected_commit="sha2")
            self.assertEqual(s2["verdict"], "failed")
            self.assertTrue(any("stale manifest commit" in err for err in s2["errors"]))

            # 3. Overwriting an explicit immutable invocation_id fails closed.
            with self.assertRaises(FileExistsError):
                reports.run_nextest_invocation(
                    report_dir=d2, label="dup",
                    command=_mock_nextest_cmd(shared_junit, _junit_xml("pg_trickle::s", [("t1", "passed", 0.1)]), 0),
                    nextest_junit=shared_junit,
                    invocation_id="fixed-id",
                )

            # 4. Duplicate intra-invocation case, orphan XML, missing label, and tampered XML all fail closed.
            d3 = root / "d3"
            reports.init_report_dir(d3, commit_sha="sha1", run_id="r1")
            dup_xml = _junit_xml("pg_trickle::s", [("t1", "passed", 0.1), ("t1", "passed", 0.1)])
            reports.run_nextest_invocation(
                report_dir=d3, label="dup-case",
                command=_mock_nextest_cmd(shared_junit, dup_xml, 0),
                nextest_junit=shared_junit,
            )
            (d3 / "invocations/orphan.junit.xml").write_bytes(dup_xml)
            s3 = reports.aggregate_reports(d3, output_junit=root / "o3.xml", require_labels=["missing-phase"])
            self.assertEqual(s3["verdict"], "failed")
            self.assertTrue(any("duplicate test case" in err for err in s3["errors"]))
            self.assertTrue(any("orphan JUnit files" in err for err in s3["errors"]))
            self.assertTrue(any("missing required invocation label" in err for err in s3["errors"]))

            # 5. Tampered XML SHA-256 mismatch rejected.
            d4 = root / "d4"
            reports.init_report_dir(d4, commit_sha="sha1", run_id="r1")
            reports.run_nextest_invocation(
                report_dir=d4, label="ok",
                command=_mock_nextest_cmd(shared_junit, _junit_xml("pg_trickle::s", [("t1", "passed", 0.1)]), 0),
                nextest_junit=shared_junit,
            )
            xml_file = next((d4 / "invocations").glob("*.junit.xml"))
            xml_file.write_bytes(b"<testsuites/>")
            s4 = reports.aggregate_reports(d4, output_junit=root / "o4.xml")
            self.assertEqual(s4["verdict"], "failed")
            self.assertTrue(any("SHA-256 mismatch" in err for err in s4["errors"]))

            # 6. Zero exit code with JUnit failure, or nonzero exit with zero JUnit failures, rejected.
            d5 = root / "d5"
            reports.init_report_dir(d5, commit_sha="sha1", run_id="r1")
            reports.run_nextest_invocation(
                report_dir=d5, label="inconsistent",
                command=_mock_nextest_cmd(shared_junit, _junit_xml("pg_trickle::s", [("t1", "failed", 0.1)]), 0),
                nextest_junit=shared_junit,
            )
            s5 = reports.aggregate_reports(d5, output_junit=root / "o5.xml")
            self.assertEqual(s5["verdict"], "failed")
            self.assertTrue(any("exit_code=0 despite" in err for err in s5["errors"]))

            # 7. Missing expected case fails closed.
            d6 = root / "d6"
            reports.init_report_dir(d6, commit_sha="sha1", run_id="r1")
            rc6 = reports.run_nextest_invocation(
                report_dir=d6, label="missing-case",
                command=_mock_nextest_cmd(shared_junit, _junit_xml("pg_trickle::s", [("t1", "passed", 0.1)]), 0),
                nextest_junit=shared_junit,
                expected_cases=["s::t1", "s::t2"],
            )
            self.assertEqual(rc6, 1)
            s6 = reports.aggregate_reports(d6, output_junit=root / "o6.xml")
            self.assertEqual(s6["verdict"], "failed")
            self.assertTrue(any("missing_expected_cases" in err for err in s6["errors"]))

    def test_pgvector_report_rejects_incomplete_labels_and_run_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shared_junit = root / "nextest.xml"
            bounded_xml = _junit_xml("pg_trickle::e2e_pgvector_tests", [("test_pgvector_compat_installed_version", "passed", 0.5)])
            report_dir = root / "pgvector-0.8.1"
            reports.init_report_dir(report_dir, commit_sha="a" * 40, run_id="47854928147", run_attempt="1")
            reports.run_nextest_invocation(
                report_dir=report_dir,
                label="pgvector-bounded",
                command=_mock_nextest_cmd(shared_junit, bounded_xml, 0),
                nextest_junit=shared_junit,
            )

            missing_drift = reports.aggregate_reports(
                report_dir,
                output_junit=root / "agg-missing.xml",
                expected_commit="a" * 40,
                expected_run_id="47854928147",
                expected_run_attempt="1",
                require_labels=["pgvector-bounded", "pgvector-centroid-drift"],
            )
            self.assertEqual(missing_drift["verdict"], "failed")
            self.assertTrue(any("pgvector-centroid-drift" in err for err in missing_drift["errors"]))

            drift_xml = _junit_xml(
                "pg_trickle::e2e_pgvector_tests",
                [("test_centroid_diverse_384_dimensional_drift_matches_native_avg", "passed", 2.0)],
            )
            reports.run_nextest_invocation(
                report_dir=report_dir,
                label="pgvector-centroid-drift",
                command=_mock_nextest_cmd(shared_junit, drift_xml, 0),
                nextest_junit=shared_junit,
            )

            ok = reports.aggregate_reports(
                report_dir,
                output_junit=root / "agg-ok.xml",
                expected_commit="a" * 40,
                expected_run_id="47854928147",
                expected_run_attempt="1",
                require_labels=["pgvector-bounded", "pgvector-centroid-drift"],
            )
            self.assertEqual(ok["verdict"], "passed")

            wrong_run = reports.aggregate_reports(
                report_dir,
                output_junit=root / "agg-wrong-run.xml",
                expected_commit="a" * 40,
                expected_run_id="99999999999",
                expected_run_attempt="1",
                require_labels=["pgvector-bounded", "pgvector-centroid-drift"],
            )
            self.assertEqual(wrong_run["verdict"], "failed")
            self.assertTrue(any("stale manifest run_id" in err for err in wrong_run["errors"]))


if __name__ == "__main__":
    unittest.main()

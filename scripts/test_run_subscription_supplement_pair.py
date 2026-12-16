from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import run_subscription_supplement_pair as paired


def summary(offset: float = 0.0) -> dict:
    return {
        metric: {"n": paired.ROUNDS, "p50": 10.0 + offset, "p95": 20.0 + offset, "p99": 30.0 + offset}
        for metric in paired.METRICS
    }


def manifest() -> dict:
    return paired.make_manifest(
        harness="a" * 40,
        baseline="b" * 40,
        candidate="c" * 40,
        run_id="123",
        run_attempt="1",
    )


def prepare_provenance(plan: dict) -> None:
    for index, side in enumerate(paired.SIDES):
        digest = str(index + 1) * 64
        plan["packages"][side] = {
            "status": "complete",
            "commit": plan[f"{side}_commit"],
            "payload_digest": digest,
        }
        for version_index, version in enumerate(paired.VERSIONS):
            plan["images"][f"{side}/{version}"] = {
                "status": "verified",
                "image_id": "sha256:" + str(index * 2 + version_index + 1) * 64,
                "package_payload_digest": digest,
            }


class SubscriptionPairTests(unittest.TestCase):
    def test_matrix_is_complete_and_has_the_expected_batch_proof_count(self):
        cases = paired.case_matrix()
        self.assertEqual(len(cases), 96)
        self.assertEqual({version: sum(case["pgvector"] == version for case in cases)
                          for version in paired.VERSIONS}, {"0.8.7": 48, "1.0.0": 48})
        self.assertEqual(sum(paired.proves_batch(case) for case in cases), 60)
        self.assertEqual(sum(paired.proves_batch(case) for case in cases) * 2, 120)
        self.assertEqual(len({(case["pgvector"], paired.case_id(case)) for case in cases}), 96)
        for version in paired.VERSIONS:
            pivot_counts = {
                case["pivots"] for case in cases
                if case["pgvector"] == version and case["dimensions"] == 384
                and case["rows"] == 100_000 and case["subscriptions"] == 10
                and case["statistics"] == "analyzed" and not case["force_explicit"]
                and case["mutation"] == "single_update"
            }
            self.assertEqual(pivot_counts, {1, 10})
        self.assertEqual(
            paired.image_tag("baseline", "0.8.7"),
            "pgt-explore-subscription-baseline-0-8-7-vector:local",
        )

    def test_image_inspection_returns_the_immutable_identity(self):
        expected = "sha256:" + "a" * 64
        inspector = mock.Mock(return_value=(expected, {"Architecture": "amd64"}))
        helper = SimpleNamespace(inspect_image=inspector)
        with mock.patch.dict(sys.modules, {"run_exploratory_rag_pair": helper}):
            self.assertEqual(paired.inspect_image_id("pinned:test"), expected)
        inspector.assert_called_once_with("pinned:test")

    def test_case_argument_metadata_must_match_the_pair_plan(self):
        case = next(
            item for item in paired.case_matrix()
            if item["pgvector"] == "0.8.7" and item["rows"] == 100_000
            and item["subscriptions"] == 10 and item["dimensions"] == 384
            and not item["force_explicit"] and item["mutation"] == "single_update"
            and item["pivots"] == 1
        )
        package = Path("/tmp/baseline-package")
        output = Path("/tmp/pair-output/measurement")
        image = "pinned:vector"
        arguments = {
            "commit": "b" * 40,
            "pgvector": case["pgvector"],
            "rows": case["rows"],
            "subscriptions": case["subscriptions"],
            "pivots": case["pivots"],
            "dimensions": case["dimensions"],
            "statistics": case["statistics"],
            "mutation": case["mutation"],
            "force_explicit": case["force_explicit"],
            "warmups": paired.WARMUPS,
            "rounds": paired.ROUNDS,
            "prove_batch": True,
            "image": image,
            "package": str(package.resolve()),
            "output": str(output.resolve()),
        }
        paired.validate_argument_metadata(
            arguments, case=case, commit="b" * 40, image=image,
            package=package, output=output,
        )
        for key, wrong_value in (
            ("rows", case["rows"] + 1),
            ("subscriptions", case["subscriptions"] + 1),
            ("pivots", case["pivots"] + 1),
            ("dimensions", 768),
            ("statistics", "unanalyzed"),
            ("mutation", "small_batch"),
            ("force_explicit", True),
        ):
            changed = dict(arguments, **{key: wrong_value})
            with self.subTest(argument=key), self.assertRaisesRegex(ValueError, f"argument {key}"):
                paired.validate_argument_metadata(
                    changed, case=case, commit="b" * 40, image=image,
                    package=package, output=output,
                )

    def test_candidate_can_also_be_the_pinned_harness_revision(self):
        plan = paired.make_manifest(
            harness="c" * 40,
            baseline="b" * 40,
            candidate="c" * 40,
            run_id="123",
            run_attempt="1",
        )
        self.assertEqual(plan["harness_commit"], plan["candidate_commit"])

    def test_pair_plan_is_counterbalanced_and_rejects_missing_cells(self):
        plan = manifest()
        self.assertEqual(plan["expected_pair_count"], 96)
        self.assertEqual(plan["expected_timing_runs"], 192)
        self.assertEqual(plan["expected_batch_diagnostics"], 120)
        self.assertEqual(plan["expected_cli_invocations"], 312)
        paired.validate_manifest(plan, require_complete=False)
        starts = [entry["order"][0] for entry in plan["cases"]]
        self.assertEqual(starts.count("baseline"), 48)
        self.assertEqual(starts.count("candidate"), 48)
        self.assertTrue(all(entry["order"] == paired.pair_order(index)
                            for index, entry in enumerate(plan["cases"])))
        incomplete = copy.deepcopy(plan)
        incomplete["cases"].pop()
        with self.assertRaisesRegex(ValueError, "missing one or more"):
            paired.validate_manifest(incomplete, require_complete=False)

    def test_successful_execution_records_order_and_pair_comparisons(self):
        plan = manifest()
        prepare_provenance(plan)
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            paired.atomic_json(output / "status.json", plan)

            def invoke(entry: dict, side: str, record: dict) -> dict:
                version = entry["configuration"]["pgvector"]
                return {
                    "summary_ms": summary(0.0 if side == "baseline" else 2.0),
                    "commit": plan[f"{side}_commit"],
                    "package_payload_digest": plan["packages"][side]["payload_digest"],
                    "image_id": plan["images"][f"{side}/{version}"]["image_id"],
                    "diagnostic_batch_proven": record["batch_proof_expected"],
                }

            result = paired.run_cases(plan, output, invoke)
            self.assertEqual(result["status"], "complete")
            paired.validate_manifest(result, require_complete=True)
            self.assertEqual(result["cases"][0]["executed_order"], ["baseline", "candidate"])
            self.assertEqual(result["cases"][0]["comparison"]["refresh_ms"]["p50"]["delta_ms"], 2.0)
            self.assertEqual(result["cases"][0]["comparison"]["refresh_ms"]["p50"]["ratio"], 1.2)

    def test_failure_retains_completed_and_failed_outputs_and_leaves_rest_unrun(self):
        plan = manifest()
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            paired.atomic_json(output / "status.json", plan)
            calls = 0

            def invoke(entry: dict, side: str, record: dict) -> dict:
                nonlocal calls
                calls += 1
                evidence = output / f"attempt-{calls}.log"
                evidence.write_text(f"retained {entry['case_id']} {side}\n", encoding="utf-8")
                record["evidence"] = evidence.name
                if calls == 2:
                    raise RuntimeError("sample failed")
                return {"summary_ms": summary()}

            with self.assertRaisesRegex(RuntimeError, "sample failed"):
                paired.run_cases(plan, output, invoke)

            retained = json.loads((output / "status.json").read_text(encoding="utf-8"))
            first = retained["cases"][0]
            self.assertEqual(retained["status"], "failed")
            self.assertEqual(first["status"], "failed")
            self.assertEqual(first["executed_order"], ["baseline", "candidate"])
            self.assertEqual(first["sides"]["baseline"]["status"], "complete")
            self.assertEqual(first["sides"]["candidate"]["status"], "failed")
            self.assertEqual(first["sides"]["candidate"]["evidence"], "attempt-2.log")
            self.assertEqual((output / "attempt-1.log").read_text(), "retained " + first["case_id"] + " baseline\n")
            self.assertEqual((output / "attempt-2.log").read_text(), "retained " + first["case_id"] + " candidate\n")
            self.assertTrue(all(entry["status"] == "not_run" for entry in retained["cases"][1:]))

    def test_completed_manifest_rejects_a_reordered_execution(self):
        plan = manifest()
        prepare_provenance(plan)
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            paired.atomic_json(output / "status.json", plan)

            def invoke(entry: dict, side: str, record: dict) -> dict:
                version = entry["configuration"]["pgvector"]
                return {
                    "summary_ms": summary(),
                    "commit": plan[f"{side}_commit"],
                    "package_payload_digest": plan["packages"][side]["payload_digest"],
                    "image_id": plan["images"][f"{side}/{version}"]["image_id"],
                    "diagnostic_batch_proven": record["batch_proof_expected"],
                }

            result = paired.run_cases(plan, output, invoke)
            broken = copy.deepcopy(result)
            broken["cases"][0]["executed_order"].reverse()
            with self.assertRaisesRegex(ValueError, "invalid execution order"):
                paired.validate_manifest(broken, require_complete=True)


if __name__ == "__main__":
    unittest.main()

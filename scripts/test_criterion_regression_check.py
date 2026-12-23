import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.criterion_regression_check import (
    PAIRED_ORDER,
    paired_order_for_seed,
    paired_order_seed,
    compare_paired_estimates,
    find_bench_pairs,
    is_material_regression,
    main,
    self_check,
)


class CriterionRegressionCheckTests(unittest.TestCase):
    @staticmethod
    def paired_samples(candidate: tuple[float, float, float], baseline: float = 2_000.0) -> list[dict]:
        candidate_values = iter(candidate)
        return [
            {
                "side": side,
                "estimates": {"group/benchmark": next(candidate_values) if side == "candidate" else baseline},
            }
            for side in PAIRED_ORDER
        ]

    def test_aa_and_known_equivalent_builds_pass(self) -> None:
        result = compare_paired_estimates(self.paired_samples((2_000.0, 2_000.0, 2_000.0)))
        self.assertEqual(result["status"], "pass")
        self.assertEqual(result["paired_repetitions"], 3)
        self.assertEqual(len(result["benchmarks"][0]["pairs"]), 3)

    def test_seeded_pair_orders_are_reproducible_and_comparable(self) -> None:
        seed = paired_order_seed("51200224531", "aa-ubuntu-24-04-refresh")
        self.assertEqual(seed, paired_order_seed("51200224531", "aa-ubuntu-24-04-refresh"))
        orders = {paired_order_for_seed(value) for value in range(6)}
        self.assertEqual(len(orders), 6)
        candidate_first_counts = sorted(
            sum(order[index] == "candidate" for index in (0, 2, 4)) for order in orders
        )
        self.assertEqual(candidate_first_counts, [1, 1, 1, 2, 2, 2])
        for order in orders:
            samples = [
                {"side": side, "estimates": {"group/benchmark": 2_000.0}}
                for side in order
            ]
            self.assertEqual(compare_paired_estimates(samples, execution_order=order)["status"], "pass")
        self.assertNotEqual(
            paired_order_for_seed(seed),
            paired_order_for_seed(paired_order_seed("51200224531", "aa-ubuntu-22-04-refresh")),
        )

    def test_nonpaired_execution_order_is_invalid(self) -> None:
        order = ("candidate", "candidate", "baseline", "baseline", "candidate", "baseline")
        samples = [{"side": side, "estimates": {"group/benchmark": 2_000.0}} for side in order]
        result = compare_paired_estimates(samples, execution_order=order)
        self.assertEqual(result["status"], "invalid_measurement")

    def test_historical_same_orientation_pairs_remain_comparable(self) -> None:
        order = ("candidate", "baseline") * 3
        samples = [
            {"side": side, "estimates": {"group/benchmark": 2_000.0}}
            for side in order
        ]
        self.assertEqual(compare_paired_estimates(samples, execution_order=order)["status"], "pass")

    def test_deliberate_material_regression_fails_without_weakening_policy(self) -> None:
        result = compare_paired_estimates(self.paired_samples((2_250.0, 2_250.0, 2_250.0)))
        self.assertEqual(result["status"], "regression")
        self.assertGreater(result["benchmarks"][0]["median_regression_pct"], 10.0)
        self.assertGreaterEqual(result["benchmarks"][0]["median_delta_ns"], 250.0)

    def test_relative_and_absolute_threshold_boundaries(self) -> None:
        self.assertEqual(
            compare_paired_estimates(self.paired_samples((2_750.0,) * 3, baseline=2_500.0))["status"],
            "pass",
        )
        self.assertEqual(
            compare_paired_estimates(self.paired_samples((2_751.0,) * 3, baseline=2_500.0))["status"],
            "regression",
        )
        self.assertEqual(compare_paired_estimates(self.paired_samples((2_249.0,) * 3))["status"], "pass")

    def test_percentage_change_below_absolute_floor_does_not_fail(self) -> None:
        result = compare_paired_estimates(self.paired_samples((2_200.0, 2_200.0, 2_200.0)))
        self.assertEqual(result["status"], "pass")
        self.assertAlmostEqual(result["benchmarks"][0]["median_regression_pct"], 10.0)
        self.assertLess(result["benchmarks"][0]["median_delta_ns"], 250.0)

    def test_isolated_material_pair_is_a_diagnostic_warning(self) -> None:
        result = compare_paired_estimates(self.paired_samples((2_301.0, 2_000.0, 2_000.0)))
        self.assertEqual(result["status"], "pass")
        self.assertEqual(result["benchmarks"][0]["material_regression_pairs"], 1)
        self.assertEqual(
            result["diagnostic_warnings"],
            [{
                "code": "material_pair_outliers_below_median_gate",
                "benchmark": "group/benchmark",
                "pairs": [1],
            }],
        )

    def test_missing_malformed_or_incomplete_samples_are_invalid(self) -> None:
        valid = self.paired_samples((2_000.0, 2_000.0, 2_000.0))
        malformed = self.paired_samples((2_000.0, 2_000.0, 2_000.0))
        malformed[1]["estimates"]["group/benchmark"] = float("nan")
        for samples in (valid[:-1], malformed):
            with self.subTest(samples=len(samples)):
                self.assertEqual(compare_paired_estimates(samples)["status"], "invalid_measurement")

    def test_candidate_cannot_drop_a_baseline_benchmark(self) -> None:
        samples = self.paired_samples((2_000.0, 2_000.0, 2_000.0))
        for sample in samples:
            if sample["side"] == "candidate":
                sample["estimates"] = {"candidate-only": 2_000.0}
        result = compare_paired_estimates(samples)
        self.assertEqual(result["status"], "invalid_measurement")
        self.assertIn("omitted baseline benchmarks", result["errors"][0])

    def test_negative_control_self_check_covers_aa_and_deliberate_regression(self) -> None:
        self.assertIsNone(self_check())

    def test_missing_evidence_directory_is_not_a_pass(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            with patch("sys.argv", ["criterion_regression_check.py", "--dir", str(Path(temp) / "missing")]):
                self.assertEqual(main(), 1)

    def test_named_baseline_pairs_criterion_point_estimates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            criterion_dir = Path(tmp) / "criterion"
            benchmark_dir = criterion_dir / "group" / "benchmark"
            baseline = benchmark_dir / "0.105.3" / "estimates.json"
            candidate = benchmark_dir / "new" / "estimates.json"
            baseline.parent.mkdir(parents=True)
            candidate.parent.mkdir(parents=True)
            baseline.write_text(json.dumps({"mean": {"point_estimate": 100.0}}))
            candidate.write_text(json.dumps({"mean": {"point_estimate": 109.0}}))

            self.assertEqual(
                find_bench_pairs(criterion_dir, "0.105.3"),
                [("group/benchmark", 100.0, 109.0)],
            )

    def test_missing_or_malformed_named_baseline_is_not_silently_dropped(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            criterion_dir = Path(tmp) / "criterion"
            benchmark_dir = criterion_dir / "group" / "benchmark"
            candidate = benchmark_dir / "new" / "estimates.json"
            candidate.parent.mkdir(parents=True)
            candidate.write_text(json.dumps({"mean": {"point_estimate": 109.0}}))

            with self.assertRaisesRegex(ValueError, "missing baseline"):
                find_bench_pairs(criterion_dir, "v0.110.0")

            baseline = benchmark_dir / "v0.110.0" / "estimates.json"
            baseline.parent.mkdir(parents=True)
            baseline.write_text("not json")
            with self.assertRaisesRegex(ValueError, "malformed"):
                find_bench_pairs(criterion_dir, "v0.110.0")

    def test_materiality_floor_keeps_small_percentage_changes_visible_but_ungated(self) -> None:
        self.assertFalse(is_material_regression(12.125, 14.929, 0.10, 50.0))
        self.assertFalse(is_material_regression(324.868, 366.041, 0.10, 50.0))
        self.assertFalse(is_material_regression(121.873, 138.091, 0.10, 50.0))
        self.assertTrue(is_material_regression(100.0, 151.0, 0.10, 50.0))

    def test_json_reports_subfloor_regression_and_raw_maximum(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            criterion_dir = Path(tmp) / "criterion"
            benchmark_dir = criterion_dir / "frontier_json" / "serialize_1"
            baseline = benchmark_dir / "0.105.3" / "estimates.json"
            candidate = benchmark_dir / "new" / "estimates.json"
            baseline.parent.mkdir(parents=True)
            candidate.parent.mkdir(parents=True)
            baseline.write_text(json.dumps({"mean": {"point_estimate": 121.873}}))
            candidate.write_text(json.dumps({"mean": {"point_estimate": 138.091}}))
            output = Path(tmp) / "comparison.json"

            with patch(
                "sys.argv",
                [
                    "criterion_regression_check.py",
                    "--threshold", "0.10",
                    "--minimum-delta-ns", "50",
                    "--baseline", "0.105.3",
                    "--require-pairs",
                    "--dir", str(criterion_dir),
                    "--json-output", str(output),
                ],
            ):
                self.assertEqual(main(), 0)

            result = json.loads(output.read_text())
            self.assertEqual(result["maximum_mean_regression_pct"], 0.0)
            self.assertEqual(result["minimum_absolute_delta_ns"], 50.0)
            self.assertAlmostEqual(result["maximum_raw_mean_regression_pct"], 13.307, places=2)
            self.assertEqual(len(result["subfloor_regressions"]), 1)


if __name__ == "__main__":
    unittest.main()

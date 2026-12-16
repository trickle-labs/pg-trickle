"""Tests for exact single-coordinate and complete RAG matrix planning."""

import json
import tempfile
import unittest
from pathlib import Path

from plan_exploratory_rag_matrix import plan, write_github_output


HARNESS = "a" * 40
BASELINE = "b" * 40
CANDIDATE = "c" * 40


class ExploratoryRagPlanTests(unittest.TestCase):
    def test_single_coordinate_keeps_existing_dispatch_shape(self):
        result = plan(f"exploratory-rag-pair|{HARNESS}|{BASELINE}|{CANDIDATE}|0.8.7|100000|1536", HARNESS)
        self.assertEqual(result["mode"], "single")
        self.assertEqual(result["coordinates"], [{"pgvector": "0.8.7", "rows": 100000, "dimensions": 1536}])

    def test_matrix_expands_full_version_row_and_dimension_product(self):
        result = plan(f"exploratory-rag-matrix|{HARNESS}|{BASELINE}|{CANDIDATE}", HARNESS)
        coordinates = result["coordinates"]
        self.assertEqual(result["mode"], "matrix")
        self.assertEqual(len(coordinates), 12)
        self.assertEqual(len({(c["pgvector"], c["rows"], c["dimensions"]) for c in coordinates}), 12)
        self.assertEqual({c["pgvector"] for c in coordinates}, {"0.8.7", "1.0.0"})
        self.assertEqual({c["rows"] for c in coordinates}, {10000, 100000})
        self.assertEqual({c["dimensions"] for c in coordinates}, {384, 768, 1536})

    def test_rejects_unpinned_or_unsupported_selector_values(self):
        invalid = (
            f"exploratory-rag-pair|{HARNESS}|{BASELINE}|{CANDIDATE}|0.8.6|10000|384",
            f"exploratory-rag-pair|{HARNESS}|{BASELINE}|{CANDIDATE}|1.0.0|1000|384",
            f"exploratory-rag-pair|{HARNESS}|{BASELINE}|{CANDIDATE}|1.0.0|10000|512",
            f"exploratory-rag-matrix|{HARNESS}|{BASELINE}|{BASELINE}",
            f"exploratory-rag-matrix|{HARNESS.upper()}|{BASELINE}|{CANDIDATE}",
            f"exploratory-rag-matrix|{'d' * 40}|{BASELINE}|{CANDIDATE}",
            f"exploratory-rag-matrix|{HARNESS}|{BASELINE}|{CANDIDATE}|extra",
        )
        for selector in invalid:
            with self.subTest(selector=selector), self.assertRaises(ValueError):
                plan(selector, HARNESS)

    def test_github_output_keeps_matrix_json_on_one_line(self):
        result = plan(f"exploratory-rag-matrix|{HARNESS}|{BASELINE}|{CANDIDATE}", HARNESS)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "output"
            write_github_output(path, result)
            values = dict(line.split("=", 1) for line in path.read_text().splitlines())
        self.assertEqual(values["mode"], "matrix")
        self.assertEqual(values["harness"], HARNESS)
        self.assertEqual(values["baseline"], BASELINE)
        self.assertEqual(values["candidate"], CANDIDATE)
        self.assertEqual(json.loads(values["coordinates"]), result["coordinates"])


if __name__ == "__main__":
    unittest.main()

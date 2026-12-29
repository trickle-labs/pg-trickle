"""Regression check for the pending-row benchmark log summarizer."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SUMMARIZER = Path(__file__).resolve().parents[1] / "benchmarks/monitor-pending-rows/summarize.py"


class PendingRowsSummarizerTests(unittest.TestCase):
    def test_pgbench_six_column_logs_report_nearest_rank_percentiles(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for revision in ("baseline", "candidate"):
                for case in ("small", "large"):
                    directory = root / revision
                    directory.mkdir(exist_ok=True)
                    path = directory / f"{case}-1-raw.0"
                    path.write_text(
                        "0 0 1000 0 0 0\n0 0 2000 0 0 0\n"
                        "0 0 3000 0 0 0\n0 0 4000 0 0 0\n",
                        encoding="utf-8",
                    )

            subprocess.run([sys.executable, str(SUMMARIZER), str(root)], check=True)
            summary = json.loads((root / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["candidate"]["small"]["samples"], 4)
            self.assertEqual(summary["candidate"]["small"]["p50_us"], 2000)
            self.assertEqual(summary["candidate"]["small"]["p95_us"], 4000)


if __name__ == "__main__":
    unittest.main()

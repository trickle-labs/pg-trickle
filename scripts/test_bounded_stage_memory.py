"""Exercise the SPI sample-growth oracle without requiring a Docker image."""

import runpy
import unittest
from pathlib import Path


PROBE = Path(__file__).resolve().parents[1] / "tests/repro/bounded_stage_memory.py"
assert_bounded_growth = runpy.run_path(str(PROBE))["assert_bounded_growth"]


class BoundedStageMemoryTests(unittest.TestCase):
    def test_reported_narrow_samples_pass(self):
        assert_bounded_growth("poll", 512, 10616, 35008)
        assert_bounded_growth("cdc", 512, 35520, 35520)

    def test_sampling_slack_boundary(self):
        for mode in ("poll", "cdc"):
            for width, slack in ((512, 98304), (4096, 327680)):
                with self.subTest(mode=mode, width=width):
                    small = 10000
                    assert_bounded_growth(mode, width, small, small + slack)
                    with self.assertRaisesRegex(AssertionError, "grew with cardinality"):
                        assert_bounded_growth(mode, width, small, small + slack + 1)

    def test_growth_below_absolute_ceiling_is_rejected(self):
        for mode in ("poll", "cdc"):
            for width in (512, 4096):
                with self.subTest(mode=mode, width=width):
                    with self.assertRaisesRegex(AssertionError, "grew with cardinality"):
                        assert_bounded_growth(mode, width, 50000, 600000)

    def test_smaller_large_sample_is_allowed(self):
        for width in (512, 4096):
            with self.subTest(width=width):
                assert_bounded_growth("poll", width, 50000, 10000)


if __name__ == "__main__":
    unittest.main()

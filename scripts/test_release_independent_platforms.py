"""Offline regression witnesses for independent release platform execution."""
import json
import subprocess
import textwrap
import unittest
from pathlib import Path

import release_qualification_plan as plan


ROOT = Path(__file__).resolve().parents[1]


class IndependentPlatformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = (ROOT / ".github/workflows/release.yml").read_text()
        cls.contract = json.loads((ROOT / "tests/release/v0.111.0-qualification.json").read_text())

    def test_linux_does_not_wait_for_other_builds(self):
        plan.validate_workflow_dag(self.contract, self.workflow)
        # Completed prerequisites: other-platform job is pending or cancelled.
        # Each Linux lane is enabled by its own two successful dependencies.
        passed = {"preflight", "s1-release", "build-linux-amd64", "test-release"}
        for name in ("qualification-heavy", "qualification-regular",
                     "qualification-unsafe-asan", "qualification-field-regressions"):
            with self.subTest(name=name):
                deps = plan._needs(plan._job_block(self.workflow, name), name)
                self.assertTrue(deps <= passed)
                self.assertNotIn("build-release", deps)
                self.assertFalse(deps <= (passed - {"test-release"}))
                self.assertFalse(deps <= (passed - {"build-linux-amd64"}))

    def test_dependency_mutations_fail_closed(self):
        for old, new in (
            ("    needs: build-linux-amd64\n", "    needs: build-release\n"),
            ("    needs: [build-linux-amd64, test-release]",
             "    needs: [build-linux-amd64, build-release, test-release]"),
            ("    steps: *release_package_steps", "    steps: []"),
            ("artifact_suffix: macos-arm64", "artifact_suffix: linux-amd64"),
            ("id: evidence\n        if: always() && needs.build-release.result == 'success'",
             "id: evidence\n        if: always()"),
            ("for stage in \"$BUILD_LINUX\" \"$BUILD\" \"$SMOKE\"",
             "for stage in \"$BUILD\" \"$SMOKE\""),
        ):
            with self.subTest(old=old):
                altered = self.workflow.replace(old, new, 1)
                self.assertNotEqual(altered, self.workflow)
                with self.assertRaises(ValueError):
                    plan.validate_workflow_dag(self.contract, altered)

    def test_final_result_gate_blocks_missing_packages(self):
        block = plan._job_block(self.workflow, "publication-result")
        script = textwrap.dedent(block.split("        run: |\n", 1)[1])
        required = ("BUILD_LINUX", "BUILD", "SMOKE", "QUALIFICATION_HEAVY",
                    "QUALIFICATION_REGULAR", "QUALIFICATION_ASAN", "QUALIFICATION_FIELD",
                    "QUALIFICATION", "CNPG_IMAGES", "GITHUB_RELEASE", "CNPG_MANIFEST")
        passing = dict.fromkeys(required, "success")
        manual = dict(passing, GITHUB_RELEASE="skipped", CNPG_MANIFEST="skipped")
        for stage, outcome in (("BUILD", "cancelled"), ("BUILD", "failure"),
                               ("BUILD_LINUX", "failure"), ("SMOKE", "failure"),
                               ("QUALIFICATION_ASAN", "failure"), ("QUALIFICATION", "skipped"),
                               ("CNPG_IMAGES", "skipped")):
            with self.subTest(stage=stage, outcome=outcome):
                env = dict(manual, GITHUB_EVENT_NAME="workflow_dispatch",
                           QUALIFICATION_ONLY="true", PUBLICATION_ONLY="false")
                self.assertEqual(subprocess.run(["bash", "-ec", script], env=env,
                                                capture_output=True).returncode, 0)
                env[stage] = outcome
                self.assertNotEqual(subprocess.run(["bash", "-ec", script], env=env,
                                                   capture_output=True).returncode, 0)


if __name__ == "__main__":
    unittest.main()

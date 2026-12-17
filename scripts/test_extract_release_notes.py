"""Regression coverage for exact release-note extraction and workflow wiring."""

import contextlib
import io
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import extract_release_notes as extractor


ROOT = Path(__file__).resolve().parent.parent


class ReleaseNotesTests(unittest.TestCase):
    def test_stable_does_not_match_prerelease_or_longer_version(self):
        source = (
            "## [Unreleased]\nFuture work\n"
            "## [10.109.0] — Different version\nDifferent only\n"
            "## [0.109.0-rc1] - 2026-12-16\nRC only\n"
            "## [0.109.0] - 2026-12-17\nStable only\n"
            "### Upgrading\nRequired repair\n"
            "## [0.108.3] — Previous release\nOld only\n"
        )
        self.assertEqual(
            extractor.extract_release_notes(source, "0.109.0"),
            "Stable only\n### Upgrading\nRequired repair",
        )
        self.assertEqual(extractor.extract_release_notes(source, "0.109.0-rc1"), "RC only")

    def test_historical_heading_and_last_entry(self):
        source = "## [0.1.0] — Initial Release\nFirst release.\n### Added\n- Stream tables.\n"
        self.assertEqual(
            extractor.extract_release_notes(source, "0.1.0"),
            "First release.\n### Added\n- Stream tables.",
        )

    def test_ignore_version_examples_in_fenced_blocks(self):
        source = (
            "## [0.2.0] - 2026-12-17\n"
            "````markdown\n## [0.1.0]\nExample only\n```\n````\n"
            "### Upgrading\n~~~markdown\n## [0.1.0]\n~~~\nRepair.\n"
            "## [0.1.0]\nReal older release.\n"
        )
        self.assertIn("Repair.", extractor.extract_release_notes(source, "0.2.0"))
        self.assertEqual(extractor.extract_release_notes(source, "0.1.0"), "Real older release.")

    def test_reject_missing_duplicate_empty_and_unreleased(self):
        cases = (
            ("## [0.2.0-rc1]\nRC only\n", "0.2.0", "found 0"),
            ("## [0.2.0]\nOne\n## [0.2.0]\nTwo\n", "0.2.0", "found 2"),
            ("## [0.2.0]\n \n## [0.1.0]\nOld\n", "0.2.0", "empty"),
            ("## [Unreleased]\nFuture\n", "Unreleased", "Expected a version"),
        )
        for source, version, error in cases:
            with self.subTest(version=version, error=error):
                with self.assertRaisesRegex(ValueError, error):
                    extractor.extract_release_notes(source, version)

    def test_multiline_github_output_keeps_literal_eof_and_unicode(self):
        notes = "Fixed café.\nEOF\n### Upgrading\nALTER EXTENSION pg_trickle UPDATE;"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "output"
            path.write_text("existing=value\n", encoding="utf-8")
            extractor.write_github_output(path, notes)
            first, heading, *remaining = path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(first, "existing=value")
            self.assertTrue(heading.startswith("notes<<"))
            self.assertEqual(remaining[-1], heading.removeprefix("notes<<"))
            self.assertEqual("\n".join(remaining[:-1]), notes)

    def test_github_output_chooses_another_delimiter_on_collision(self):
        first = uuid.UUID(int=1)
        second = uuid.UUID(int=2)
        notes = f"Example\nrelease_notes_{first.hex}\nEnd."
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "output"
            with patch.object(extractor.uuid, "uuid4", side_effect=[first, second]):
                extractor.write_github_output(path, notes)
            self.assertEqual(
                path.read_text(encoding="utf-8"),
                f"notes<<release_notes_{second.hex}\n{notes}\nrelease_notes_{second.hex}\n",
            )

    def test_cli_failure_does_not_write_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "CHANGELOG.md"
            path.write_text("## [0.2.0-rc1]\nRC only\n", encoding="utf-8")
            output = Path(tmp) / "output"
            with contextlib.redirect_stderr(io.StringIO()) as stderr:
                result = extractor.main(
                    ["--changelog", str(path), "--version", "0.2.0", "--github-output", str(output)]
                )
            self.assertEqual(result, 1)
            self.assertIn("found 0", stderr.getvalue())
            self.assertFalse(output.exists())

    def test_cli_preview_and_workflow_use_same_extractor(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "CHANGELOG.md"
            path.write_text("## [0.2.0]\nRelease notes.\n", encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(extractor.main(["--changelog", str(path), "--version", "0.2.0"]), 0)
            self.assertEqual(stdout.getvalue(), "Release notes.\n")

        workflow = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        start = workflow.index("- name: Extract changelog for this version")
        end = workflow.index("- name: Create GitHub Release", start)
        step = workflow[start:end]
        self.assertIn("python3 scripts/extract_release_notes.py", step)
        self.assertIn('--version "$VERSION"', step)
        self.assertIn('--github-output "$GITHUB_OUTPUT"', step)
        self.assertNotIn("index($0, ver)", step)
        self.assertIn("body: ${{ steps.changelog.outputs.notes }}", workflow[end:])


if __name__ == "__main__":
    unittest.main()

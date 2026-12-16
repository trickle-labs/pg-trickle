import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class MachineOptionsTests(unittest.TestCase):
    def run_runner(self, arguments, expected=0, shell="bash"):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            capture = directory / "args.json"
            cargo = directory / "cargo"
            cargo.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "open(os.environ['ARG_CAPTURE'], 'w').write(json.dumps(sys.argv[1:]))\n",
                encoding="utf-8",
            )
            cargo.chmod(0o755)
            docker = directory / "docker"
            docker.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            docker.chmod(0o755)
            environment = os.environ.copy()
            environment.update(
                PATH=f"{directory}:{environment['PATH']}",
                ARG_CAPTURE=str(capture),
                PGT_RELEASE_MACHINE_FORMAT="1",
                PGT_RELEASE_NEXTEST_RETRIES="0",
            )
            result = subprocess.run(
                [shell, "scripts/run_e2e_tests.sh", "--test", "example", *arguments],
                cwd=root, env=environment, text=True, capture_output=True, check=False,
            )
            self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
            return json.loads(capture.read_text(encoding="utf-8")) if capture.exists() else None

    def test_machine_defaults_are_added_once(self):
        args = self.run_runner([])
        self.assertEqual(args.count("--no-fail-fast"), 1)
        self.assertEqual(args.count("--retries"), 1)
        self.assertEqual(args[args.index("--retries") + 1], "0")
        self.assertEqual(args[args.index("--message-format") + 1], "libtest-json-plus")

    def test_explicit_machine_flags_are_not_duplicated(self):
        for arguments in (["--retries", "0", "--no-fail-fast"], ["--retries=0", "--nff"]):
            with self.subTest(arguments=arguments):
                args = self.run_runner(arguments)
                self.assertEqual(sum(x == "--retries" or x.startswith("--retries=") for x in args), 1)
                self.assertEqual(sum(x in ("--no-fail-fast", "--nff") for x in args), 1)

    def test_machine_flags_precede_libtest_separator(self):
        args = self.run_runner(["--", "--retries"])
        separator = args.index("--")
        self.assertLess(args.index("--message-format"), separator)
        self.assertLess(args.index("--no-fail-fast"), separator)
        self.assertLess(args.index("--retries"), separator)
        self.assertEqual(args[separator + 1 :], ["--retries"])

    def test_conflicting_machine_flags_are_rejected(self):
        for flag in (
            "--fail-fast", "--ff", "--max-fail", "--max-fail=1",
            "--message-format", "--message-format=json",
        ):
            with self.subTest(flag=flag):
                self.assertIsNone(self.run_runner([flag], expected=2))

    def test_system_bash_handles_empty_and_present_libtest_arguments(self):
        self.assertEqual(self.run_runner([], shell="/bin/bash").count("--retries"), 1)
        args = self.run_runner(["--", "example"], shell="/bin/bash")
        self.assertEqual(args[args.index("--") + 1 :], ["example"])


if __name__ == "__main__":
    unittest.main()

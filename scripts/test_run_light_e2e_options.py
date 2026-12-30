import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


@unittest.skipUnless(os.name == "posix", "light-E2E runner requires bash")
class LightE2eRunnerOptionsTests(unittest.TestCase):
    def run_runner(
        self,
        arguments,
        machine_format=False,
        disable_nextest=False,
        cargo_exit_code=0,
        expected_exit_code=0,
    ):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            package = directory / "package"
            (package / "usr/share/postgresql/18/extension").mkdir(parents=True)
            (package / "usr/lib/postgresql/18/lib").mkdir(parents=True)
            (package / "usr/share/postgresql/18/extension/pg_trickle.control").touch()
            (package / "usr/lib/postgresql/18/lib/pg_trickle.so").touch()

            capture = directory / "args.json"
            bin_dir = directory / "bin"
            bin_dir.mkdir()
            cargo = bin_dir / "cargo"
            cargo.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "with open(os.environ['ARG_CAPTURE'], 'w', encoding='utf-8') as f:\n"
                "    json.dump(sys.argv[1:], f)\n"
                "sys.exit(int(os.environ.get('CARGO_EXIT_CODE', '0')))\n",
                encoding="utf-8",
            )
            cargo.chmod(0o755)
            cargo_nextest = bin_dir / "cargo-nextest"
            cargo_nextest.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            cargo_nextest.chmod(0o755)
            docker = bin_dir / "docker"
            docker.write_text(
                "#!/bin/sh\n"
                "case \"$1\" in\n"
                "  create) printf 'mock-container\\n' ;;\n"
                "  inspect) printf '55432\\n' ;;\n"
                "  logs) printf 'PostgreSQL init process complete; ready for start up.\\n' ;;\n"
                "  exec) case \"$*\" in *'SHOW server_version'*) printf '18.6\\n' ;; esac ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            docker.chmod(0o755)
            pg_isready = bin_dir / "pg_isready"
            pg_isready.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            pg_isready.chmod(0o755)

            environment = os.environ.copy()
            environment.update(
                PATH=f"{bin_dir}{os.pathsep}{environment.get('PATH', '')}",
                ARG_CAPTURE=str(capture),
                PGT_EXTENSION_DIR=str(package),
                PGT_LIGHT_E2E_RUN_ID="light-runner-options-test",
                PGT_DISABLE_NEXTEST="1" if disable_nextest else "0",
                CARGO_EXIT_CODE=str(cargo_exit_code),
            )
            if machine_format:
                environment["PGT_RELEASE_MACHINE_FORMAT"] = "1"
                environment["PGT_RELEASE_NEXTEST_RETRIES"] = "0"
            else:
                environment.pop("PGT_RELEASE_MACHINE_FORMAT", None)

            result = subprocess.run(
                ["/bin/bash", str(root / "scripts/run_light_e2e_tests.sh"), *arguments],
                cwd=root,
                env=environment,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(result.returncode, expected_exit_code, result.stdout + result.stderr)
            return json.loads(capture.read_text(encoding="utf-8"))

    def test_empty_optional_capture_args_reach_nextest(self):
        args = self.run_runner(["--test", "e2e_smoke_tests"])
        self.assertEqual(args[:5], ["nextest", "run", "--features", "light-e2e", "--test"])
        self.assertNotIn("--no-capture", args)

    def test_no_capture_and_ignored_options_reach_nextest(self):
        args = self.run_runner(["--test", "e2e_smoke_tests", "--no-capture", "--ignored"])
        self.assertIn("--no-capture", args)
        self.assertEqual(args[args.index("--run-ignored") + 1], "only")

    def test_machine_format_preserves_capture_and_ignored_options(self):
        args = self.run_runner(
            ["--test", "e2e_smoke_tests", "--no-capture", "--ignored"],
            machine_format=True,
        )
        self.assertIn("--no-capture", args)
        self.assertEqual(args[args.index("--run-ignored") + 1], "only")
        self.assertEqual(args[args.index("--message-format") + 1], "libtest-json-plus")
        self.assertEqual(args[args.index("--retries") + 1], "0")

    def test_machine_format_empty_capture_args_stay_optional(self):
        args = self.run_runner(["--test", "e2e_smoke_tests"], machine_format=True)
        self.assertNotIn("--no-capture", args)
        self.assertEqual(args[args.index("--message-format") + 1], "libtest-json-plus")
        self.assertEqual(args[args.index("--retries") + 1], "0")

    def test_cargo_fallback_preserves_no_capture_and_ignored_options(self):
        args = self.run_runner(
            ["--test", "e2e_smoke_tests", "--no-capture", "--ignored"],
            disable_nextest=True,
        )
        self.assertIn("--", args)
        self.assertIn("--ignored", args)
        self.assertIn("--nocapture", args)

    def test_runner_preserves_cargo_failure_status_for_all_argument_paths(self):
        arguments = ["--test", "e2e_smoke_tests", "--no-capture", "--ignored"]
        for name, machine_format, disable_nextest in (
            ("nextest", False, False),
            ("machine format", True, False),
            ("cargo fallback", False, True),
        ):
            with self.subTest(path=name):
                self.run_runner(
                    arguments,
                    machine_format=machine_format,
                    disable_nextest=disable_nextest,
                    cargo_exit_code=7,
                    expected_exit_code=7,
                )


if __name__ == "__main__":
    unittest.main()

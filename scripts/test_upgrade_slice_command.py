"""Exercise the upgrade slice's actual workflow command with controlled outcomes."""

import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


class UpgradeSliceCommandTests(unittest.TestCase):
    def test_upgrade_platform_hint_preserves_build_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            docker = Path(directory) / "docker"
            docker.write_text('#!/bin/sh\nif [ "$1" = build ]; then exit 17; fi\necho linux/arm64\n')
            docker.chmod(0o755)
            env = {**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"],
                   "DOCKER_DEFAULT_PLATFORM": "linux/amd64"}
            result = subprocess.run(["bash", "tests/build_e2e_upgrade_image.sh", "0.110.0", "0.111.0"],
                                    cwd=Path(__file__).resolve().parents[1], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 17)
            self.assertIn("export DOCKER_DEFAULT_PLATFORM=linux/arm64", result.stderr)

    def test_upgrade_image_builder_uses_requested_tag(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            docker = Path(directory) / "docker"
            build_args = Path(directory) / "build-args"
            docker.write_text('#!/bin/sh\nif [ "$1" = build ]; then printf "%s\\n" "$@" > "$BUILD_ARGS"; fi\n')
            docker.chmod(0o755)
            env = {**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"],
                   "BUILD_ARGS": str(build_args), "PGS_UPGRADE_IMAGE": "pg_trickle_upgrade_e2e:isolated-test"}
            subprocess.run(["bash", "tests/build_e2e_upgrade_image.sh", "0.108.1", "0.109.0"],
                           cwd=root, env=env, check=True, capture_output=True, text=True)
            self.assertIn("-t\npg_trickle_upgrade_e2e:isolated-test\n", build_args.read_text())

    def test_published_upgrade_runners_select_the_cargo_target(self):
        # A stale target silently skips the selected Rust case. Exercise the
        # actual shell dispatch without downloading or installing any package.
        scripts = Path(__file__).resolve().parent
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "scripts").mkdir()
            (root / "tests").mkdir()
            for command in ("curl", "tar"):
                (root / command).symlink_to("/usr/bin/true")
            # Consume the checksum line like shasum. An early exit can SIGPIPE the producer.
            checksum = root / "shasum"
            checksum.write_text('#!/bin/sh\nread -r digest archive && test -n "$archive"\n')
            checksum.chmod(0o755)
            builder = root / "tests/build_e2e_upgrade_image.sh"
            builder.write_text('#!/bin/sh\necho "$1 $2" > built\n')
            builder.chmod(0o755)
            (root / "scripts/run_e2e_tests.sh").write_text('echo "$PGS_UPGRADE_FROM $PGS_UPGRADE_TO" > tested\n')
            env = {**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"]}
            for version in ("0.109.0", "0.110.0"):
                (root / "Cargo.toml").write_text(f'[package]\nversion = "{version}"\n')
                for runner, source in (("identity", "0.108.1"), ("pgvector", "0.108.3")):
                    with self.subTest(version=version, runner=runner):
                        subprocess.run(["bash", scripts / f"run_release_{runner}_upgrade.sh"],
                                       cwd=root, env=env, check=True)
                        for record in ("built", "tested"):
                            self.assertEqual((root / record).read_text().strip(), f"{source} {version}")
                            (root / record).unlink()

    def test_nextest_outcomes_are_preserved(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml").read_text()
        step = workflow.split("      - name: Run upgrade E2E slice\n", 1)[1]
        command = step.split("        run: |\n", 1)[1].split("\n      - name:", 1)[0]
        command = textwrap.dedent(command)

        with tempfile.TemporaryDirectory() as directory:
            cargo = Path(directory) / "cargo"
            cargo.write_text(
                '#!/bin/sh\n'
                'case " $* " in *" --no-tests fail "*) ;; *) exit 99;; esac\n'
                'echo "nextest diagnostic: $OUTCOME" >&2\n'
                'exit "$STATUS"\n'
            )
            cargo.chmod(0o755)
            for outcome, status in [("passed", 0), ("assertion failure", 100),
                                    ("build failure", 101), ("empty selection", 4)]:
                with self.subTest(outcome=outcome):
                    env = {**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"],
                           "OUTCOME": outcome, "STATUS": str(status)}
                    result = subprocess.run(["bash", "-e", "-c", command], env=env,
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, status, result.stderr)
                    self.assertIn(f"nextest diagnostic: {outcome}", result.stderr)


if __name__ == "__main__":
    unittest.main()

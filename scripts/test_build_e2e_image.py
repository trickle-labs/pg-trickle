"""Exercise the E2E build helper without building or replacing local images."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class BuildE2eImageTest(unittest.TestCase):
    def check_image(self, override, expected, *, buildx=False):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "docker.log"
            docker = Path(tmp) / "docker"
            docker.write_text(
                "#!/bin/sh\n"
                'echo "$*" >> "$DOCKER_LOG"\n'
                'case "$*" in\n'
                '  *Architecture*) echo linux/amd64 ;;\n'
                '  *Size*) echo 1024 ;;\n'
                "esac\n"
            )
            docker.chmod(0o755)
            env = {
                "PATH": tmp + os.pathsep + os.environ["PATH"],
                "DOCKER_LOG": str(log),
                "DOCKER_PLATFORM": "linux/amd64",
            }
            if override is not None:
                env["PGS_E2E_IMAGE"] = override
            if buildx:
                env.update(BUILDX_CACHE_SCOPE="test", BUILDER_IMAGE="registry.example/builder:pg18")
            subprocess.run(
                ["bash", "tests/build_e2e_image.sh"], cwd=ROOT, env=env,
                check=True, stdout=subprocess.PIPE,
            )
            inspect_builder, build, preload, inspect = [
                line.split() for line in log.read_text().splitlines()
            ]
            self.assertEqual(inspect_builder[:2], ["image", "inspect"])
            self.assertEqual(build[0], "buildx" if buildx else "build")
            self.assertEqual(build.count("-t"), 1)
            self.assertEqual(build[build.index("-t") + 1], expected)
            self.assertEqual(preload[preload.index("--entrypoint") + 1:][:2], ["initdb", expected])
            self.assertEqual(inspect[:3], ["image", "inspect", expected])

    def test_default_image(self):
        self.check_image(None, "pg_trickle_e2e:latest")
        self.check_image("", "pg_trickle_e2e:latest")

    def test_custom_image(self):
        self.check_image("pg_trickle_e2e:task", "pg_trickle_e2e:task")
        ref = "registry.example:5000/pg-trickle/e2e"
        self.check_image(ref, ref + ":latest")
        self.check_image(ref + ":task", ref + ":task", buildx=True)

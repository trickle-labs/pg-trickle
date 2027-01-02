import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import call, patch

from scripts.run_pgxn_preflight import (
    PREVIOUS_VERSION,
    VERSION,
    run_upgrade_boundary,
    stage_candidate_for_smoke,
    validate_pgxn_members,
)


class PgxnPreflightTests(unittest.TestCase):
    def names(self):
        root = f"pg_trickle-{VERSION}/"
        return [
            f"{root}Cargo.toml",
            f"{root}Cargo.lock",
            f"{root}Makefile",
            f"{root}pg_trickle.control",
            f"{root}META.json",
            f"{root}vendor/pgrx-pg-sys/Cargo.toml",
            f"{root}vendor/pgrx-pg-sys/LICENSE",
            f"{root}vendor/pgrx-pg-sys/src/submodules/ffi.rs",
            f"{root}vendor/pgrx-pg-sys/src/submodules/panic.rs",
            f"{root}vendor/pgrx-pg-sys/src/submodules/pg_try.rs",
            f"{root}sql/archive/pg_trickle--{VERSION}.sql",
            f"{root}sql/pg_trickle--{PREVIOUS_VERSION}--{VERSION}.sql",
        ]

    def test_valid_release_inputs(self):
        validate_pgxn_members(self.names(), VERSION)

    def test_missing_build_input_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "required build/install inputs"):
            validate_pgxn_members([name for name in self.names() if not name.endswith("Cargo.lock")], VERSION)
        with self.assertRaisesRegex(ValueError, "required build/install inputs"):
            validate_pgxn_members([name for name in self.names() if not name.endswith("submodules/panic.rs")], VERSION)

    def test_future_migration_fails_closed(self):
        major, minor, patch_num = map(int, VERSION.split("."))
        future = f"{major}.{minor}.{patch_num + 1}"
        names = self.names() + [f"pg_trickle-{VERSION}/sql/pg_trickle--{VERSION}--{future}.sql"]
        with self.assertRaisesRegex(ValueError, "future migration"):
            validate_pgxn_members(names, VERSION)

    def test_benchmark_content_is_excluded(self):
        with self.assertRaisesRegex(ValueError, "benchmark"):
            validate_pgxn_members(self.names() + [f"pg_trickle-{VERSION}/benchmarks/raw.json"], VERSION)

    def test_stage_candidate_for_smoke_preserves_upgrade_migration_and_docker_layout(self):
        with TemporaryDirectory() as temporary:
            candidate = Path(temporary) / "candidate"
            extension = candidate / "usr/share/postgresql/18/extension"
            library = candidate / "usr/lib/postgresql/18/lib"
            extension.mkdir(parents=True)
            library.mkdir(parents=True)
            (extension / "pg_trickle.control").write_text("control")
            (extension / f"pg_trickle--{PREVIOUS_VERSION}--{VERSION}.sql").write_text("migration")
            (library / "pg_trickle.so").write_text("library")
            context = Path(temporary) / "context"

            stage_candidate_for_smoke(candidate, context)

            self.assertTrue((context / "candidate/extension/pg_trickle.control").is_file())
            self.assertTrue((context / f"candidate/extension/pg_trickle--{PREVIOUS_VERSION}--{VERSION}.sql").is_file())
            self.assertTrue((context / "candidate/lib/pg_trickle.so").is_file())

    def test_stage_candidate_for_smoke_requires_published_upgrade_migration(self):
        with TemporaryDirectory() as temporary:
            candidate = Path(temporary) / "candidate"
            extension = candidate / "usr/share/postgresql/18/extension"
            library = candidate / "usr/lib/postgresql/18/lib"
            extension.mkdir(parents=True)
            library.mkdir(parents=True)
            (extension / "pg_trickle.control").write_text("control")
            (library / "pg_trickle.so").write_text("library")

            with self.assertRaisesRegex(ValueError, "upgrade migration"):
                stage_candidate_for_smoke(candidate, Path(temporary) / "context")

    @patch("scripts.run_pgxn_preflight.run")
    def test_upgrade_boundary_uses_candidate_and_overlay_image(self, run):
        env = {"PATH": "/usr/bin"}
        image = run_upgrade_boundary("candidate-image", "a" * 40, env)
        self.assertEqual(image, "pg_trickle_upgrade_e2e:release-boundary-aaaaaaaaaaaa")
        self.assertEqual(run.call_args_list, [
            call(
                ["bash", "tests/build_e2e_upgrade_image.sh", "0.106.1", VERSION],
                env={
                    "PATH": "/usr/bin",
                    "PGS_E2E_BASE_IMAGE": "candidate-image",
                    "PGS_UPGRADE_IMAGE": image,
                },
            ),
            call(
                ["bash", "tests/test_upgrade_boundary.sh"],
                env={"PATH": "/usr/bin", "PGS_E2E_IMAGE": image},
            ),
        ])


if __name__ == "__main__":
    unittest.main()

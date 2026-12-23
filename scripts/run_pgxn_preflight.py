#!/usr/bin/env python3
"""Build, install, and upgrade smoke-test the candidate from its PGXN source archive."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path
from zipfile import ZipFile

if __package__:
    from .release_install_attestation import payload_digest, payload_files
else:
    from release_install_attestation import payload_digest, payload_files


ROOT = Path(__file__).resolve().parents[1]


def _resolve_versions() -> tuple[str, str]:
    qualification_env = os.environ.get("PGT_QUALIFICATION_PATH")
    if qualification_env:
        contract = json.loads(Path(qualification_env).read_text(encoding="utf-8"))
        version = str(contract["release_version"])
        source_versions = contract.get("source_versions", [])
    else:
        version = str(tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]["version"])
        contract_path = ROOT / f"tests/release/v{version}-qualification.json"
        if contract_path.is_file():
            contract = json.loads(contract_path.read_text(encoding="utf-8"))
            source_versions = contract.get("source_versions", [])
        else:
            source_versions = ["0.109.0"]
    previous = max(source_versions, key=lambda item: tuple(map(int, item.split(".")))) if source_versions else "0.109.0"
    return version, previous


VERSION, PREVIOUS_VERSION = _resolve_versions()


def validate_pgxn_members(names: list[str], version: str) -> None:
    root = f"pg_trickle-{version}/"
    required = {
        f"{root}Cargo.toml",
        f"{root}Cargo.lock",
        f"{root}Makefile",
        f"{root}pg_trickle.control",
        f"{root}META.json",
        f"{root}sql/archive/pg_trickle--{version}.sql",
        f"{root}vendor/pgrx-pg-sys/Cargo.toml",
        f"{root}vendor/pgrx-pg-sys/LICENSE",
        f"{root}vendor/pgrx-pg-sys/src/submodules/ffi.rs",
        f"{root}vendor/pgrx-pg-sys/src/submodules/panic.rs",
        f"{root}vendor/pgrx-pg-sys/src/submodules/pg_try.rs",
    }
    missing = sorted(required - set(names))
    if missing:
        raise ValueError(f"PGXN archive is missing required build/install inputs: {missing}")
    if any(name.startswith((f"{root}benchmarks/", f"{root}tests/")) for name in names):
        raise ValueError("PGXN archive contains benchmark, qualification, or test content")
    target = tuple(map(int, version.split(".")))
    for name in names:
        match = re.fullmatch(rf"{re.escape(root)}sql/pg_trickle--(\d+\.\d+\.\d+)--(\d+\.\d+\.\d+)\.sql", name)
        if match and tuple(map(int, match[2].split("."))) > target:
            raise ValueError(f"PGXN archive contains a future migration: {name}")


def run(command: list[str], *, env: dict[str, str] | None = None, cwd: Path = ROOT) -> None:
    print("$ " + " ".join(command), flush=True)
    subprocess.run(command, cwd=cwd, env=env, check=True)


def stage_candidate_for_smoke(candidate: Path, context: Path) -> None:
    extension = candidate / "usr/share/postgresql/18/extension"
    library = candidate / "usr/lib/postgresql/18/lib"
    if not (extension / "pg_trickle.control").is_file():
        raise ValueError("source-package install did not produce the extension control file")
    if not list(library.glob("pg_trickle.*")):
        raise ValueError("source-package install did not produce the extension library")
    expected_migration = (
        f"pg_trickle--0.109.0--{VERSION}.sql"
        if PREVIOUS_VERSION == "0.109.0"
        else f"pg_trickle--{PREVIOUS_VERSION}--{VERSION}.sql"
    )
    if not (extension / expected_migration).is_file():
        raise ValueError("source-package install did not produce the published-version upgrade migration")
    package = context / "candidate"
    shutil.copytree(library, package / "lib")
    shutil.copytree(extension, package / "extension")


def run_upgrade_boundary(image: str, commit: str, env: dict[str, str]) -> str:
    upgrade_image = f"pg_trickle_upgrade_e2e:release-boundary-{commit[:12]}"
    build_env = env.copy()
    build_env.update({"PGS_E2E_BASE_IMAGE": image, "PGS_UPGRADE_IMAGE": upgrade_image})
    run(["bash", "tests/build_e2e_upgrade_image.sh", "0.106.1", VERSION], env=build_env)
    boundary_env = env.copy()
    boundary_env["PGS_E2E_IMAGE"] = upgrade_image
    run(["bash", "tests/test_upgrade_boundary.sh"], env=boundary_env)
    return upgrade_image


def main() -> int:
    commit = os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT", "")
    measurement_value = os.environ.get("PGS_RELEASE_MEASUREMENT_JSON", "")
    if not measurement_value:
        print("ERROR: release runner did not provide a measurement output path", file=sys.stderr)
        return 2
    measurement = Path(measurement_value)
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        print("ERROR: release runner did not provide a full candidate commit", file=sys.stderr)
        return 2
    if not measurement.is_absolute():
        measurement = ROOT / measurement
    archive = ROOT / f"pg_trickle-{VERSION}.zip"
    if archive.exists() or archive.is_symlink():
        print(f"ERROR: refusing to overwrite {archive}", file=sys.stderr)
        return 2

    try:
        with tempfile.TemporaryDirectory(prefix="pgt-pgxn-preflight-") as temporary:
            work = Path(temporary)
            run([sys.executable, "scripts/package_pgxn.py", f"v{VERSION}", commit])
            run([sys.executable, "scripts/verify_pgxn_archive.py", str(archive)])
            run(["./scripts/check_version_sync.sh", "--expected-tag", f"v{VERSION}", "--archive", str(archive)])
            with ZipFile(archive) as package:
                validate_pgxn_members(package.namelist(), VERSION)
                package.extractall(work / "source")
            source = work / "source" / f"pg_trickle-{VERSION}"
            run([sys.executable, "scripts/check_upgrade_boundary.py", str(source / "sql")])

            pg_config = Path(subprocess.check_output(["cargo", "pgrx", "info", "path", "pg18"], text=True).strip()) / "bin/pg_config"
            run(["make", "all", f"PG_CONFIG={pg_config}"], cwd=source)
            installed = work / "candidate"
            run(["make", "install", f"PG_CONFIG={pg_config}", f"DESTDIR={installed}"], cwd=source)
            stage_candidate_for_smoke(installed, work / "context")
            source_install_files = payload_files(installed)
            source_install_payload = {
                "files": source_install_files,
                "sha256": payload_digest(source_install_files),
            }

            image = f"pg_trickle_e2e:pgxn-preflight-{commit[:12]}"
            run(["docker", "build", "--platform=linux/amd64", "-t", image,
                 "-f", str(ROOT / "tests/Dockerfile.release-e2e"), str(work / "context")])
            e2e_env = os.environ.copy()
            e2e_env.update({
                "PGS_E2E_IMAGE": image,
                "PGS_E2E_PLATFORM": "linux/amd64",
                "PGT_EXTENSION_DIR": str(installed),
            })
            run(["bash", "scripts/run_e2e_tests.sh", "--test", "e2e_smoke_tests", "--retries", "0"], env=e2e_env)
            upgrade_image = run_upgrade_boundary(image, commit, e2e_env)
            upgrade_env = os.environ.copy()
            upgrade_env["PGT_EXTENSION_DIR"] = str(installed)
            run(["bash", "scripts/qualify_live_package_upgrade.sh", PREVIOUS_VERSION, VERSION], env=upgrade_env)
            image_id = subprocess.check_output(["docker", "image", "inspect", image, "--format", "{{.Id}}"], text=True).strip()
            upgrade_image_id = subprocess.check_output(
                ["docker", "image", "inspect", upgrade_image, "--format", "{{.Id}}"], text=True
            ).strip()
            package_bytes = archive.read_bytes()
            previous_key = f"published_v{PREVIOUS_VERSION.replace('.', '_')}_upgrade"
            previous_case = f"published-v{PREVIOUS_VERSION}-upgrade"
            measurement.write_text(json.dumps({
                "schema_version": 1,
                "extension_version": VERSION,
                "candidate_commit": commit,
                "pgxn_archive": {
                    "path": archive.name,
                    "bytes": len(package_bytes),
                    "sha256": hashlib.sha256(package_bytes).hexdigest(),
                },
                "source_build": "passed",
                "source_install_payload": source_install_payload,
                "fresh_install_smoke": "passed",
                previous_key: "passed",
                "supported_upgrade_matrix": "passed",
                "unsupported_source_and_overlay_containment": "passed",
                "e2e_image_id": image_id,
                "upgrade_boundary_image_id": upgrade_image_id,
                "cases": [
                    {"id": "archive-build-and-verification", "status": "passed"},
                    {"id": "source-build", "status": "passed"},
                    {"id": "fresh-install-smoke", "status": "passed"},
                    {"id": previous_case, "status": "passed"},
                    {"id": "supported-upgrade-matrix", "status": "passed"},
                    {"id": "unsupported-source-and-overlay-containment", "status": "passed"},
                ],
            }, indent=2) + "\n", encoding="utf-8")
        return 0
    except (OSError, ValueError, subprocess.CalledProcessError, json.JSONDecodeError) as error:
        print(f"ERROR: PGXN source-package preflight failed: {error}", file=sys.stderr)
        return 1
    finally:
        archive.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())

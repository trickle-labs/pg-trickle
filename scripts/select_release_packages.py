#!/usr/bin/env python3
"""Select exact package archives from unmerged Release workflow downloads."""

import argparse
import hashlib
import json
import os
import tomllib
import zipfile
from pathlib import Path

if __package__:
    from .release_evidence import package_identity
else:
    from release_evidence import package_identity


def only_file(directory: Path, name: str) -> Path:
    path = directory / name
    if (directory.is_symlink() or not directory.is_dir() or list(directory.iterdir()) != [path]
            or path.is_symlink() or not path.is_file() or not path.stat().st_size):
        raise ValueError(f"expected exactly one nonempty file {path}")
    return path


def select_packages(directory: Path, contract: dict, candidate: str, platform: str | None = None) -> list[Path]:
    version = contract["release_version"]
    major = contract["postgresql_major"]
    specs = {item["platform"]: item for item in contract["artifacts"]}
    if not specs or len(specs) != len(contract["artifacts"]):
        raise ValueError("missing or duplicate package platforms in qualification contract")
    if platform is not None:
        specs = {platform: specs[platform]}
    else:
        run, attempt = int(os.environ["GITHUB_RUN_ID"]), int(os.environ["GITHUB_RUN_ATTEMPT"])
        route = directory / f"release-publication-route-{run}-{attempt}"
        metadata = only_file(route, "RELEASE-PUBLICATION-ROUTE.json")
        if json.loads(metadata.read_bytes()) != {
            "schema_version": 1, "workflow_run_id": run, "run_attempt": attempt,
            "release_tag": os.environ["GITHUB_REF_NAME"], "release_head_sha": candidate,
            "route": "normal-qualification", "publication_contract_sha256": None,
        }:
            raise ValueError("unexpected release routing metadata")
        unexpected = set(directory.iterdir()) - {route} - {directory / f"release-{key}" for key in specs}
        if unexpected:
            raise ValueError(f"unexpected release artifacts: {sorted(unexpected)}")

    packages = []
    for key, spec in specs.items():
        if spec["id"] != key or spec["version"] != version or spec["postgresql_major"] != major:
            raise ValueError(f"inconsistent package contract for {key}")
        wrapper = directory / f"release-{key}"
        if platform is None and not spec.get("required", True) and not wrapper.exists() and not wrapper.is_symlink():
            continue
        root = f"pg_trickle-{version}-pg{major}-{key}"
        suffix = ".zip" if key == "windows-amd64" else ".tar.gz"
        path = only_file(wrapper, root + suffix)
        if zipfile.is_zipfile(path) != (suffix == ".zip"):
            raise ValueError(f"unexpected archive format for {path}")
        package_identity(path, contract, candidate, expected_root=root)
        packages.append(path)
    return packages


def verify_qualified_packages(packages: list[Path], evidence: dict, version: str, candidate: str) -> None:
    if (evidence["status"] != "passed" or evidence["release_version"] != version
            or evidence["candidate_commit"] != candidate):
        raise ValueError("qualification evidence does not match the release")
    expected = sorted((item["artifact_id"], Path(item["path"]).name, item["sha256"])
                      for item in evidence["artifacts"] if item["build_status"] == "passed")
    actual = sorted((path.parent.name.removeprefix("release-"), path.name, hashlib.sha256(path.read_bytes()).hexdigest())
                    for path in packages)
    if actual != expected:
        raise ValueError("release packages or checksums differ from qualification evidence")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--platform")
    parser.add_argument("--evidence", type=Path)
    args = parser.parse_args()
    try:
        version = tomllib.loads(Path("Cargo.toml").read_text())["package"]["version"]
        contract = json.loads(Path(f"tests/release/v{version}-qualification.json").read_bytes())
        if contract["release_version"] != version:
            raise ValueError("qualification version differs from Cargo.toml")
        candidate = os.environ["GITHUB_SHA"]
        packages = select_packages(args.directory, contract, candidate, args.platform)
        if args.evidence:
            verify_qualified_packages(packages, json.loads(args.evidence.read_bytes()), version, candidate)
        for path in packages:
            print(path)
    except (KeyError, OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()

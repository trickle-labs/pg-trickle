#!/usr/bin/env python3
"""Load and validate the pinned TimescaleDB compatibility matrix."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any


MATRIX_PATH = Path(__file__).resolve().parents[1] / "tests/release/timescaledb-compatibility-matrix.json"
SUPPORTED_ARCHITECTURES = {"linux/amd64", "linux/arm64"}
SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
POSTGRES_RE = re.compile(r"^18\.\d+$")
CASE_RE = re.compile(r"^[a-zA-Z0-9_]+::test_[a-zA-Z0-9_]+$")
LIFECYCLE_DISPOSITIONS = {
    "supported-differential",
    "supported-protected-recovery",
    "verified-physical-only",
    "conditionally-supported",
    "rejected-by-pg-trickle",
    "rejected-upstream",
    "unavailable-upstream",
}
CONDITIONAL_DISPOSITIONS = {
    "conditionally-supported",
    "rejected-by-pg-trickle",
    "rejected-upstream",
    "unavailable-upstream",
}


def validate_matrix(matrix: dict[str, Any]) -> dict[str, Any]:
    if matrix.get("schema_version") != 1 or matrix.get("postgres_major") != 18:
        raise ValueError("unsupported TimescaleDB compatibility matrix schema or PostgreSQL major")
    case_sets = matrix.get("case_sets")
    configurations = matrix.get("configurations")
    if not isinstance(case_sets, dict) or not isinstance(configurations, list) or not configurations:
        raise ValueError("matrix must declare non-empty case_sets and configurations")
    for set_id, cases in case_sets.items():
        if not isinstance(set_id, str) or not set_id or not isinstance(cases, list) or not cases:
            raise ValueError(f"matrix case set {set_id!r} must be a non-empty list")
        if len(cases) != len(set(cases)) or any(not isinstance(case, str) or not CASE_RE.fullmatch(case) for case in cases):
            raise ValueError(f"matrix case set {set_id!r} contains malformed or duplicate cases")

    lifecycle_contract = matrix.get("lifecycle_operation_contract")
    if not isinstance(lifecycle_contract, dict) or not lifecycle_contract:
        raise ValueError("matrix must declare a non-empty lifecycle operation contract")
    for operation, contract in lifecycle_contract.items():
        if not isinstance(operation, str) or not operation or not isinstance(contract, dict):
            raise ValueError(f"lifecycle operation {operation!r} must have an object contract")
        witnesses = contract.get("witness_cases")
        if (
            not isinstance(witnesses, list)
            or not witnesses
            or any(not isinstance(case, str) or not CASE_RE.fullmatch(case) for case in witnesses)
            or len(witnesses) != len(set(witnesses))
        ):
            raise ValueError(f"lifecycle operation {operation!r} must declare unique witness cases")
        if "condition" in contract and (not isinstance(contract["condition"], str) or not contract["condition"].strip()):
            raise ValueError(f"lifecycle operation {operation!r} has an invalid condition")

    ids: set[str] = set()
    release_suite_ids: set[str] = set()
    pairs: set[tuple[str, str]] = set()
    versions: set[str] = set()
    images: set[str] = set()
    timescaledb_count = 0
    postgres_count = 0
    for config in configurations:
        if not isinstance(config, dict):
            raise ValueError("matrix configuration entries must be objects")
        config_id = config.get("id")
        if not isinstance(config_id, str) or not config_id or config_id in ids:
            raise ValueError(f"matrix configuration ID is missing or duplicated: {config_id!r}")
        ids.add(config_id)
        release_suite_id = config.get("release_suite_id")
        if not isinstance(release_suite_id, str) or not release_suite_id or release_suite_id in release_suite_ids:
            raise ValueError(f"{config_id}: release suite ID is missing or duplicated")
        release_suite_ids.add(release_suite_id)
        pg_version = config.get("postgres_version")
        if not isinstance(pg_version, str) or not POSTGRES_RE.fullmatch(pg_version):
            raise ValueError(f"{config_id}: unsupported PostgreSQL version {pg_version!r}")
        if config.get("kind") not in {"timescaledb", "postgres"}:
            raise ValueError(f"{config_id}: unsupported configuration kind")
        base_image = config.get("base_image")
        if not isinstance(base_image, str) or "@sha256:" not in base_image:
            raise ValueError(f"{config_id}: base image must be pinned by digest")
        index_digest = base_image.rsplit("@", 1)[-1]
        if not SHA256_RE.fullmatch(index_digest):
            raise ValueError(f"{config_id}: base image has an invalid digest")
        architectures = config.get("supported_architectures")
        if not isinstance(architectures, list) or not architectures or len(architectures) != len(set(architectures)):
            raise ValueError(f"{config_id}: supported_architectures must be a non-empty unique list")
        if not set(architectures) <= SUPPORTED_ARCHITECTURES:
            raise ValueError(f"{config_id}: unsupported runner architecture")
        arch_digests = config.get("base_image_arch_digests")
        if not isinstance(arch_digests, dict):
            raise ValueError(f"{config_id}: base_image_arch_digests must be an object")
        if config["kind"] == "timescaledb":
            timescaledb_count += 1
            ts_version = config.get("timescaledb_version")
            if not isinstance(ts_version, str) or not VERSION_RE.fullmatch(ts_version):
                raise ValueError(f"{config_id}: invalid TimescaleDB version {ts_version!r}")
            pair = (pg_version, ts_version)
            if pair in pairs:
                raise ValueError(f"{config_id}: duplicate PostgreSQL/TimescaleDB pair {pair!r}")
            pairs.add(pair)
            versions.add(ts_version)
            if f"pg{pg_version}-ts{ts_version}" not in base_image:
                raise ValueError(f"{config_id}: pinned image tag does not identify its declared versions")
            if not config.get("expected_upstream_rejections"):
                raise ValueError(f"{config_id}: expected upstream rejections must be explicit")
            dispositions = config.get("lifecycle_dispositions")
            if not isinstance(dispositions, dict) or set(dispositions) != set(lifecycle_contract):
                raise ValueError(f"{config_id}: lifecycle dispositions must cover the operation contract exactly")
            selected_cases = set(case_sets[config["case_set"]])
            for operation, contract in lifecycle_contract.items():
                disposition = dispositions[operation]
                if not isinstance(disposition, str) or disposition not in LIFECYCLE_DISPOSITIONS:
                    raise ValueError(f"{config_id}: {operation} has unknown lifecycle disposition {disposition!r}")
                if disposition in CONDITIONAL_DISPOSITIONS and not contract.get("condition"):
                    raise ValueError(f"{config_id}: {operation} requires an evidence-backed condition")
                missing_witnesses = set(contract["witness_cases"]) - selected_cases
                if missing_witnesses:
                    raise ValueError(f"{config_id}: {operation} witnesses are not selected: {sorted(missing_witnesses)}")
        else:
            postgres_count += 1
            if config.get("timescaledb_version") is not None:
                raise ValueError(f"{config_id}: native PostgreSQL configuration must not declare a TimescaleDB version")
        if set(arch_digests) != set(architectures) or any(
            not isinstance(digest, str) or not SHA256_RE.fullmatch(digest)
            for digest in arch_digests.values()
        ):
            raise ValueError(f"{config_id}: platform image digests do not match supported architectures")
        case_set = config.get("case_set")
        if case_set not in case_sets:
            raise ValueError(f"{config_id}: unknown or missing case set {case_set!r}")
        if not isinstance(config.get("e2e_image"), str) or not config["e2e_image"]:
            raise ValueError(f"{config_id}: missing E2E image tag")
        if config["e2e_image"] in images:
            raise ValueError(f"{config_id}: duplicate E2E image tag")
        images.add(config["e2e_image"])
        if set(config.get("qualification_tiers", [])) != {"A", "B", "C"}:
            raise ValueError(f"{config_id}: qualification_tiers must include A, B, and C")
        if not isinstance(config.get("tier_a_default", False), bool):
            raise ValueError(f"{config_id}: tier_a_default must be boolean")
        if not config.get("upstream_capability_differences") or not config.get("package_provenance"):
            raise ValueError(f"{config_id}: capability and package provenance requirements are required")

    if timescaledb_count < 3 or len(versions) < 3:
        raise ValueError("matrix must contain at least three distinct verified TimescaleDB releases")
    if postgres_count < 1:
        raise ValueError("matrix must contain at least one native PostgreSQL control")
    forward = matrix.get("forward_compatibility", {})
    if forward.get("status") not in {"available", "blocked-by-upstream-availability"}:
        raise ValueError("matrix must declare forward compatibility availability")
    return matrix


def load_matrix(path: Path = MATRIX_PATH) -> dict[str, Any]:
    try:
        matrix = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"could not load compatibility matrix {path}: {error}") from error
    if not isinstance(matrix, dict):
        raise ValueError("compatibility matrix must be a JSON object")
    return validate_matrix(matrix)


def configuration(matrix: dict[str, Any], config_id: str) -> dict[str, Any]:
    for config in matrix["configurations"]:
        if config["id"] == config_id:
            return config
    raise ValueError(f"unknown TimescaleDB compatibility configuration ID: {config_id!r}")


def configuration_for_version(matrix: dict[str, Any], version: str) -> dict[str, Any]:
    matches = [
        config for config in matrix["configurations"]
        if config["kind"] == "timescaledb" and config["timescaledb_version"] == version
    ]
    if len(matches) != 1:
        raise ValueError(f"unknown or ambiguous TimescaleDB version: {version!r}")
    return matches[0]


def required_cases(matrix: dict[str, Any], config: dict[str, Any]) -> list[str]:
    cases = matrix["case_sets"].get(config["case_set"])
    if not isinstance(cases, list) or not cases:
        raise ValueError(f"{config['id']}: required test-case selection is empty")
    return list(cases)


def lifecycle_capability_results(
    matrix: dict[str, Any],
    config: dict[str, Any],
    observed_cases: list[dict[str, str]],
    *,
    suite_passed: bool,
) -> dict[str, dict[str, Any]]:
    if config["kind"] != "timescaledb":
        return {}
    status_by_case = {case.get("id"): case.get("status") for case in observed_cases}
    results = {}
    for operation, contract in matrix["lifecycle_operation_contract"].items():
        witnesses = contract["witness_cases"]
        qualified = suite_passed and all(status_by_case.get(case) == "passed" for case in witnesses)
        result = {
            "expected_disposition": config["lifecycle_dispositions"][operation],
            "disposition": config["lifecycle_dispositions"][operation] if qualified else "unqualified",
            "qualified": qualified,
            "witness_cases": witnesses,
            "observed_witnesses": [
                {"id": case, "status": status_by_case.get(case, "not-observed")}
                for case in witnesses
            ],
        }
        if "condition" in contract:
            result["condition"] = contract["condition"]
        results[operation] = result
    return results


def configurations_for_tier(matrix: dict[str, Any], tier: str, config_id: str | None = None) -> list[str]:
    if tier not in {"A", "B", "C"}:
        raise ValueError(f"unknown qualification tier: {tier!r}")
    if config_id:
        config = configuration(matrix, config_id)
        if tier not in config["qualification_tiers"]:
            raise ValueError(f"{config_id}: not qualified for tier {tier}")
        return [config_id]
    if tier == "A":
        selected = [config["id"] for config in matrix["configurations"] if config.get("tier_a_default")]
        if not selected:
            raise ValueError("matrix declares no Tier A default configurations")
        return selected
    return [config["id"] for config in matrix["configurations"]]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matrix", type=Path, default=MATRIX_PATH)
    sub = parser.add_subparsers(dest="command", required=True)
    show = sub.add_parser("show")
    show.add_argument("config_id")
    show.add_argument("field", choices=("base_image", "e2e_image", "timescaledb_version", "postgres_version", "kind"))
    resolve = sub.add_parser("resolve")
    resolve.add_argument("selector", help="stable configuration ID or a unique TimescaleDB version")
    resolve.add_argument("field", choices=("id", "base_image", "e2e_image", "timescaledb_version", "postgres_version", "kind"))
    select = sub.add_parser("select")
    select.add_argument("--tier", choices=("A", "B", "C"), required=True)
    select.add_argument("--config-id")
    platform = sub.add_parser("platform")
    platform.add_argument("config_id")
    platform.add_argument("platform")
    args = parser.parse_args(argv)
    matrix = load_matrix(args.matrix)
    if args.command == "show":
        print(configuration(matrix, args.config_id)[args.field] or "")
    elif args.command == "resolve":
        try:
            config = configuration(matrix, args.selector)
        except ValueError:
            config = configuration_for_version(matrix, args.selector)
        print(config[args.field] or "")
    elif args.command == "select":
        print(json.dumps(configurations_for_tier(matrix, args.tier, args.config_id)))
    else:
        try:
            config = configuration(matrix, args.config_id)
        except ValueError:
            config = configuration_for_version(matrix, args.config_id)
        if args.platform not in config["supported_architectures"]:
            raise ValueError(f"{args.config_id}: unsupported runner architecture {args.platform!r}")
        print(args.platform)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        raise SystemExit(2)

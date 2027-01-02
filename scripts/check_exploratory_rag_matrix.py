#!/usr/bin/env python3
"""Fail closed unless every requested exploratory RAG coordinate is complete."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

import plan_exploratory_rag_matrix as planner


def read_json(root: Path, relative: str) -> dict:
    path = root
    for part in Path(relative).parts:
        path = path / part
        if path.is_symlink():
            raise ValueError(f"evidence path is a symlink: {relative}")
    if not path.is_file():
        raise ValueError(f"missing evidence file: {relative}")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"evidence is not an object: {relative}")
    return value


def read_lines(root: Path, relative: str) -> list[str]:
    path = root
    for part in Path(relative).parts:
        path = path / part
        if path.is_symlink():
            raise ValueError(f"evidence path is a symlink: {relative}")
    if not path.is_file():
        raise ValueError(f"missing evidence file: {relative}")
    return path.read_text(encoding="utf-8").splitlines()


def key_values(lines: list[str]) -> dict[str, str]:
    values = {}
    for line in lines:
        key, separator, value = line.partition("=")
        if not separator or not key or key in values:
            raise ValueError("malformed or duplicate key in evidence metadata")
        values[key] = value
    return values


def coordinate_key(value: dict) -> tuple[str, int, int]:
    if not isinstance(value, dict) or set(value) != {"pgvector", "rows", "dimensions"}:
        raise ValueError("invalid coordinate record")
    key = value["pgvector"], value["rows"], value["dimensions"]
    if key[0] not in planner.VERSIONS or key[1] not in planner.ROW_COUNTS or key[2] not in planner.DIMENSIONS:
        raise ValueError("unsupported coordinate record")
    return key


def validate_attempt(root: Path, attempt: dict, sequence: int, side: str, commit: str,
                     coord: tuple[str, int, int], image: str, payload_digest: str) -> None:
    directory = f"measurements/{sequence:02d}-{side}"
    if attempt.get("sequence") != sequence or attempt.get("side") != side \
            or attempt.get("status") != "complete" or attempt.get("directory") != directory:
        raise ValueError(f"attempt {sequence} is missing, incomplete, or out of order")
    cleanup = read_json(root, f"{directory}/cleanup.json")
    if cleanup.get("errors") != []:
        raise ValueError(f"attempt {sequence} did not clean up cleanly")
    stats = read_lines(root, f"{directory}/docker-stats.jsonl")
    if not any((lambda sample: isinstance(sample, dict) and sample.get("stats") and not sample.get("error"))
               (json.loads(line)) for line in stats if line.strip()):
        raise ValueError(f"attempt {sequence} has no successful resource sample")

    measurement = f"{directory}/measurement"
    checkpoint = read_json(root, f"{measurement}/checkpoint.json")
    before = read_json(root, f"{measurement}/attestation-before.json")
    after = read_json(root, f"{measurement}/attestation-after.json")
    observation = before.get("observation")
    if (checkpoint.get("status") != "complete" or checkpoint.get("release_qualification") is not False
        or checkpoint.get("result_kind") != "exploratory-package-measurement"
        or checkpoint.get("candidate_commit") != commit or checkpoint.get("rows") != coord[1]
        or checkpoint.get("dimensions") != coord[2] or len(checkpoint.get("samples", [])) != 3
        or checkpoint.get("package_payload_digest") != payload_digest
        or before.get("status") != "verified" or after.get("status") != "verified"
        or not isinstance(observation, dict) or before.get("observation") != after.get("observation")
        or observation.get("kind") != "exploratory-package-attestation"
        or observation.get("release_qualification") is not False
        or observation.get("candidate_commit") != commit or observation.get("image_id") != image
        or observation.get("pgvector_version") != coord[0]
        or observation.get("payload_digest") != payload_digest
        or not isinstance(observation.get("package_provenance"), dict)
        or observation["package_provenance"].get("payload_digest") != payload_digest
        or checkpoint.get("attestation") != observation
        or checkpoint.get("final_attestation") != observation):
        raise ValueError(f"attempt {sequence} lacks matching measurement and package evidence")


def validate_coordinate(artifact: Path, coord: tuple[str, int, int], harness: str,
                        baseline: str, candidate: str, run_id: str, run_attempt: str) -> dict:
    version, rows, dimensions = coord
    job = key_values(read_lines(artifact, "job.txt"))
    expected_job = {"run_id": run_id, "run_attempt": run_attempt, "job_status": "success",
                    "pgvector": version, "rows": str(rows), "dimensions": str(dimensions),
                    "harness": harness, "baseline": baseline, "candidate": candidate}
    if job != expected_job:
        raise ValueError("hosted job metadata does not match the requested coordinate")
    revisions = key_values(read_lines(artifact, "revisions.txt"))
    if revisions != {"harness": harness, "baseline": baseline, "candidate": candidate}:
        raise ValueError("revision metadata does not match the requested revisions")

    root = artifact / "pair"
    if root.is_symlink() or not root.is_dir():
        raise ValueError("pair evidence is missing")
    pair = read_json(root, "status.json")
    if (pair.get("status") != "complete" or pair.get("kind") != "exploratory-rag-pair"
        or pair.get("release_qualification") is not False or pair.get("harness_commit") != harness
        or pair.get("pgvector") != version or pair.get("rows") != rows
        or pair.get("dimensions") != dimensions or pair.get("github_run_id") != run_id
        or pair.get("github_run_attempt") != run_attempt):
        raise ValueError("pair status does not match the requested run and coordinate")

    sides = pair.get("sides")
    expected_sides = (("baseline", baseline), ("candidate", candidate))
    if not isinstance(sides, list) or len(sides) != 2:
        raise ValueError("pair does not contain both source builds")
    prepared = {}
    for entry, (side, commit) in zip(sides, expected_sides, strict=True):
        if entry.get("side") != side or entry.get("commit") != commit or entry.get("status") != "prepared":
            raise ValueError(f"{side} build does not match the requested revision")
        build = read_json(root, f"{side}/build/status.json")
        if (build.get("status") != "built" or build.get("kind") != "exploratory-source-build"
            or build.get("release_qualification") is not False or build.get("source_commit") != commit
            or build.get("harness_commit") != harness or build.get("run_id") != run_id
            or build.get("run_attempt") != run_attempt
            or not re.fullmatch(r"[0-9a-f]{64}", str(build.get("payload_digest", "")))):
            raise ValueError(f"{side} package build evidence is incomplete")
        image = read_json(root, f"{side}/image.json")
        image_id = entry.get("image_id")
        if (image.get("status") != "verified" or image.get("image_id") != image_id
            or image.get("payload_digest") != build["payload_digest"]
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", str(image_id))):
            raise ValueError(f"{side} image does not match its built package")
        prepared[side] = (commit, image_id, build["payload_digest"])

    expected_order = ("baseline", "candidate", "candidate", "baseline")
    attempts = pair.get("attempts")
    if not isinstance(attempts, list) or len(attempts) != len(expected_order):
        raise ValueError("pair does not contain four ABBA measurements")
    for sequence, (attempt, side) in enumerate(zip(attempts, expected_order, strict=True), 1):
        commit, image_id, digest = prepared[side]
        validate_attempt(root, attempt, sequence, side, commit, coord, image_id, digest)
    return {"pgvector": version, "rows": rows, "dimensions": dimensions,
            "status": "complete", "baseline_image": prepared["baseline"][1],
            "candidate_image": prepared["candidate"][1],
            "baseline_payload_digest": prepared["baseline"][2],
            "candidate_payload_digest": prepared["candidate"][2]}


def check_matrix(artifacts: Path, mode: str, harness: str, baseline: str, candidate: str,
                 coordinates: list[dict], shard_job_result: str, run_id: str, run_attempt: str) -> dict:
    summary = {"status": "failed", "mode": mode, "harness": harness, "baseline": baseline,
               "candidate": candidate, "run_id": run_id, "run_attempt": run_attempt,
               "coordinates": [], "errors": []}
    try:
        if mode not in ("single", "matrix") or (mode == "single" and len(coordinates) != 1) \
                or (mode == "matrix" and len(coordinates) != 12):
            raise ValueError("unexpected mode or coordinate count")
        keys = [coordinate_key(coord) for coord in coordinates]
        if len(set(keys)) != len(keys):
            raise ValueError("duplicate requested coordinate")
        if not all(re.fullmatch(r"[0-9a-f]{40}", value) for value in (harness, baseline, candidate)):
            raise ValueError("revisions must be full lowercase commit SHAs")
        if baseline == candidate:
            raise ValueError("baseline and candidate revisions must differ")
        if not all(re.fullmatch(r"[1-9][0-9]*", value) for value in (run_id, run_attempt)):
            raise ValueError("run identity is invalid")
        if shard_job_result != "success":
            summary["errors"].append(f"coordinate jobs concluded {shard_job_result}")
        expected = {f"exploratory-rag-{run_id}-{run_attempt}-{v}-{r}-{d}": (v, r, d)
                    for v, r, d in keys}
        if not artifacts.is_dir() or artifacts.is_symlink():
            raise ValueError("downloaded coordinate artifacts are missing")
        found = {}
        for item in artifacts.iterdir():
            if item.is_symlink() or not item.is_dir() or item.name not in expected:
                summary["errors"].append(f"unexpected artifact entry: {item.name}")
                continue
            coord = expected[item.name]
            if coord in found.values():
                summary["errors"].append(f"duplicate coordinate artifact: {coord}")
            found[item.name] = coord
        for artifact_name, coord in expected.items():
            cell = {"pgvector": coord[0], "rows": coord[1], "dimensions": coord[2], "status": "failed"}
            if artifact_name not in found:
                cell["error"] = "coordinate artifact is missing"
            else:
                try:
                    cell = validate_coordinate(artifacts / artifact_name, coord, harness, baseline,
                                              candidate, run_id, run_attempt)
                except (OSError, ValueError, KeyError, TypeError, AttributeError, json.JSONDecodeError) as error:
                    cell["error"] = str(error)
            if cell["status"] != "complete":
                summary["errors"].append(f"{coord}: {cell.get('error', 'coordinate incomplete')}")
            summary["coordinates"].append(cell)
        for side in ("baseline", "candidate"):
            field = f"{side}_payload_digest"
            digests = {cell[field] for cell in summary["coordinates"]
                       if cell["status"] == "complete" and field in cell}
            if len(digests) > 1:
                summary["errors"].append(f"{side} package payload differs across coordinates")
        if not summary["errors"]:
            summary["status"] = "complete"
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as error:
        summary["errors"].append(str(error))
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--mode", choices=("single", "matrix"), required=True)
    parser.add_argument("--harness", required=True)
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--coordinates", required=True)
    parser.add_argument("--shard-job-result", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-attempt", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        coordinates = json.loads(args.coordinates)
        if not isinstance(coordinates, list):
            raise ValueError("coordinates must be a JSON array")
    except (ValueError, json.JSONDecodeError) as error:
        coordinates = []
        summary = {"status": "failed", "errors": [str(error)], "coordinates": []}
    else:
        summary = check_matrix(args.artifacts, args.mode, args.harness, args.baseline,
                               args.candidate, coordinates, args.shard_job_result,
                               args.run_id, args.run_attempt)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"status": summary["status"], "coordinate_count": len(summary["coordinates"]),
                      "error_count": len(summary["errors"])}))
    return 0 if summary["status"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())

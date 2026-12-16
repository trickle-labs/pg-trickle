#!/usr/bin/env python3
"""Validate six retained exploratory centroid shards; this is not a release gate."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from datetime import datetime
from pathlib import Path

try:
    from scripts import release_evidence, run_exploratory_centroid_pair as pair, run_release_centroid_cost as centroid
except ModuleNotFoundError:
    import release_evidence
    import run_exploratory_centroid_pair as pair
    import run_release_centroid_cost as centroid


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def file_at(root: Path, *parts: str) -> Path:
    path = root
    for part in parts:
        require(part not in ("", ".", "..") and "/" not in part and "\\" not in part, "invalid evidence path")
        path = path / part
        require(not path.is_symlink(), "evidence path contains a symlink")
    require(path.is_file(), f"missing evidence: {path}")
    return path


def read_json(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(value, dict), f"expected JSON object: {path}")
    return value


def host_identity(root: Path) -> dict:
    lines = file_at(root, "host-cpu.txt").read_text(encoding="utf-8").splitlines()
    fields = ("Architecture", "CPU(s)", "Vendor ID", "Model name", "Thread(s) per core",
              "Core(s) per socket", "Socket(s)")
    found = {}
    for line in lines:
        name, separator, value = line.partition(":")
        if separator and name.strip() in fields:
            name = name.strip()
            require(name not in found and bool(value.strip()), "invalid CPU identity")
            found[name] = value.strip()
    require(set(found) == set(fields) and found["Architecture"] in ("x86_64", "amd64"),
            "incomplete CPU identity")
    uname = file_at(root, "host-uname.txt").read_text(encoding="utf-8").split()
    require(len(uname) >= 5 and uname[0] == "Linux" and uname[-2:] == ["x86_64", "GNU/Linux"],
            "incomplete operating system identity")
    docker_version = file_at(root, "docker-version.txt").read_text(encoding="utf-8").strip()
    architecture = file_at(root, "docker-architecture.txt").read_text(encoding="utf-8").strip()
    require(bool(docker_version) and architecture in ("x86_64", "amd64"), "incomplete Docker identity")
    return {"cpu": found, "kernel_release": uname[2], "docker_version": docker_version,
            "docker_architecture": architecture}


def check_shard(root: Path) -> dict:
    require(not root.is_symlink() and root.is_dir(), "shard must be a real directory")
    root = root.resolve()
    state = read_json(file_at(root, "status.json"))
    require(state.get("status") == "complete" and state.get("kind") == "exploratory-centroid-pair"
            and state.get("release_qualification") is False, "shard did not complete exploratorily")
    version, dimension = state.get("pgvector"), state.get("dimensions")
    require(version in centroid.SUPPORTED_PGVECTOR_VERSIONS and type(dimension) is int
            and dimension in centroid.DIMENSIONS, "unexpected shard coordinates")
    harness = state.get("harness_commit")
    require(isinstance(harness, str) and pair.SHA.fullmatch(harness) is not None, "invalid harness identity")
    sides = state.get("sides")
    require(isinstance(sides, dict) and set(sides) == {"baseline", "candidate"}, "missing build identities")
    for label in ("baseline", "candidate"):
        side = sides[label]
        require(isinstance(side, dict) and isinstance(side.get("commit"), str)
                and pair.SHA.fullmatch(side["commit"]) is not None, "invalid source identity")
        build = read_json(file_at(root, label + "-build", "status.json"))
        require(build == side.get("build") and build.get("status") == "built"
                and build.get("kind") == "exploratory-source-build" and build.get("release_qualification") is False
                and build.get("source_commit") == side["commit"]
                and build.get("harness_commit") == harness
                and build.get("run_id") == side.get("run_id")
                and build.get("run_attempt") == side.get("run_attempt")
                and build.get("payload_digest") == side.get("payload_digest"), "build identity mismatch")
        file_at(root, label + "-build", "build.log")
        file_at(root, label + "-builder-driver.log")
        archive = file_at(root, label + "-build", "exploratory-package.tar.gz")
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        provenance = side.get("provenance")
        require(isinstance(provenance, dict) and digest == side.get("archive_sha256"), "archive identity mismatch")
        require(provenance.get("platform") == "linux/amd64" and provenance.get("cargo_profile") == "release"
                and provenance.get("instrumentation") == "none" and "pg18" in provenance.get("features", [])
                and not {"pg_test", "e2e-unsafe-test-hooks"}.intersection(provenance.get("features", [])),
                "unsupported build profile")
        manifest = release_evidence.archive_payload_manifest(archive)
        identity = release_evidence.archive_identity(archive)
        require(isinstance(identity, dict) and identity.get("candidate_commit") == side["commit"]
                and identity.get("build_kind") == "exploratory-source-build"
                and identity.get("release_qualification") is False
                and manifest["files"] == provenance.get("files")
                and manifest["sha256"] == side.get("payload_digest") == provenance.get("payload_digest")
                and provenance.get("candidate_commit") == side["commit"]
                and provenance.get("run_id") == side.get("run_id")
                and provenance.get("run_attempt") == side.get("run_attempt"), "archive payload mismatch")
    require(sides["baseline"]["commit"] != sides["candidate"]["commit"], "same baseline and candidate")
    for field in ("pg_config", "features", "cargo_profile", "instrumentation", "platform"):
        require(sides["baseline"]["provenance"].get(field) == sides["candidate"]["provenance"].get(field),
                f"builds differ in {field}")
    for field in ("pg_config_sha256", "pg_config_version", "tool_versions", "command", "source_cargo_config"):
        require(field in sides["baseline"]["build"] and field in sides["candidate"]["build"],
                f"missing build field {field}")
        require(sides["baseline"]["build"].get(field) == sides["candidate"]["build"].get(field),
                f"builds differ in {field}")
    image = state.get("image_id")
    image_info = state.get("image_verification")
    require(isinstance(image, str) and pair.IMAGE.fullmatch(image) is not None
            and isinstance(image_info, dict) and image_info.get("pgvector_version") == version
            and isinstance(image_info.get("vector_so_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", image_info["vector_so_sha256"]) is not None,
            "missing image identity")
    for name in ("host-uname.txt", "host-cpu.txt", "docker-architecture.txt", "docker-version.txt", "build.log"):
        require(bool(file_at(root, name).read_bytes()), f"empty evidence: {name}")
    order = state.get("order")
    require(isinstance(order, list) and len(order) == 4 and [x.get("side") for x in order] == list(pair.ORDER),
            "wrong repetition order")
    last_end = None
    server_config = None
    run_ids: set[str] = set()
    previous_containers: set[str] = set()
    for index, entry in enumerate(order):
        require(entry.get("status") == "complete", "incomplete repetition")
        run_id = entry.get("test_run_id")
        require(isinstance(run_id, str) and re.fullmatch(r"centroid-pair-[0-9a-f]{32}", run_id) is not None
                and run_id not in run_ids, "missing or duplicate repetition identity")
        run_ids.add(run_id)
        start = datetime.fromisoformat(entry["started_at_utc"])
        end = datetime.fromisoformat(entry["completed_at_utc"])
        require(start.tzinfo is not None and end.tzinfo is not None and start <= end
                and (last_end is None or start >= last_end), "invalid repetition timing")
        last_end = end
        case_dir = f"{index + 1}-{entry['side']}"
        side = sides[entry["side"]]
        measurement = read_json(file_at(root, case_dir, "measurement.json"))
        require(measurement.get("status") == "complete" and measurement.get("candidate_commit") == side["commit"]
                and measurement.get("artifact_sha256") == side["archive_sha256"]
                and measurement.get("pgvector_version") == version, "measurement identity mismatch")
        cases = measurement.get("cases")
        require(isinstance(cases, list) and len(cases) == 6, "missing cases")
        seen = set()
        cold_logs = []
        sample_containers = []
        for case in cases:
            require(isinstance(case, dict), "invalid case")
            key = (case.get("changed_rows_per_round"), case.get("cache_mode"), case.get("concurrent_writer"))
            require(type(key[0]) is int and type(key[2]) is bool and key in {
                (r, mode, writer) for r in centroid.REWRITES for mode, writer in centroid.MODES
            } and key not in seen and case.get("dimensions") == dimension, "unexpected or duplicate case")
            seen.add(key)
            report = case.get("measurement")
            centroid.validate_measurement(report, dimension, *key)
            require(report.get("pgvector") == version, "case version mismatch")
            writer = "concurrent" if key[2] else "serial"
            stem = f"centroid-cost-{key[1]}-{writer}-{dimension}-batch-{key[0]}"
            log = file_at(root, case_dir, stem + ".log")
            stats = file_at(root, case_dir, stem + "-docker-stats.jsonl")
            require(case.get("test_log", "").endswith(f"/{case_dir}/{stem}.log")
                    and case.get("resource_file", "").endswith(f"/{case_dir}/{stem}-docker-stats.jsonl")
                    and type(case.get("resource_samples")) is int and case["resource_samples"] > 0,
                    "case evidence mismatch")
            samples = [json.loads(line) for line in stats.read_text(encoding="utf-8").splitlines()]
            require(all(isinstance(sample, dict) for sample in samples)
                    and sum(sample.get("error") is None and isinstance(sample.get("stats"), str)
                            for sample in samples) == case["resource_samples"], "resource samples mismatch")
            successful = [sample for sample in samples if sample.get("error") is None
                          and isinstance(sample.get("stats"), str)]
            for sample in successful:
                stats_data = json.loads(sample["stats"])
                require(isinstance(stats_data, dict) and all(isinstance(stats_data.get(field), str)
                        and stats_data[field] for field in ("CPUPerc", "MemUsage"))
                        and isinstance(sample.get("container_id"), str)
                        and re.fullmatch(r"[0-9a-f]{12,64}", sample["container_id"]) is not None,
                        "invalid container resource sample")
            sample_containers.append({sample["container_id"] for sample in successful})
            require(centroid.parse_measurement(log.read_text(encoding="utf-8"), dimension, *key) == report,
                    "raw benchmark output mismatch")
            if key[1] == "cold":
                cold_logs.append(log)
        file_at(root, case_dir, "runner.log")
        records_path = file_at(root, case_dir, "installation.json")
        records = json.loads(records_path.read_text(encoding="utf-8"))
        current_config = pair.validate_observations(records, cold_logs, side, image)
        observed_ids = {record["server"]["container_id"] for record in records}
        require(not (previous_containers & observed_ids), "container reused across repetitions")
        previous_containers.update(observed_ids)
        require(all(sum(full.startswith(short) for full in observed_ids) == 1
                    for ids in sample_containers for short in ids), "resource sample lacks an attested container")
        require(isinstance(current_config.get("version"), str) and all(
            isinstance(case["measurement"].get("postgres"), str)
            and case["measurement"]["postgres"].startswith("PostgreSQL " + current_config["version"])
            for case in cases), "case and observed PostgreSQL versions differ")
        require(server_config is None or server_config == current_config, "server settings changed")
        server_config = current_config
    return {"coordinates": (version, dimension), "harness": harness, "sides": sides,
            "image": image, "image_info": image_info, "server": server_config, "host": host_identity(root)}


def check_matrix(roots: list[Path]) -> dict:
    require(len(roots) == 6 and len({p.resolve() for p in roots}) == 6, "expected six distinct shard directories")
    shards = [check_shard(root) for root in roots]
    expected = {(v, d) for v in centroid.SUPPORTED_PGVECTOR_VERSIONS for d in centroid.DIMENSIONS}
    require({s["coordinates"] for s in shards} == expected, "missing or duplicate shard coordinates")
    first = shards[0]
    for shard in shards[1:]:
        require(shard["harness"] == first["harness"] and all(
            shard["sides"][side]["commit"] == first["sides"][side]["commit"]
            for side in ("baseline", "candidate")), "source or harness mismatch across shards")
        for side in ("baseline", "candidate"):
            require(shard["sides"][side]["payload_digest"] == first["sides"][side]["payload_digest"],
                    f"package payload differs across shards: {side}")
            for field in ("pg_config", "features", "cargo_profile", "instrumentation", "platform"):
                require(shard["sides"][side]["provenance"][field] == first["sides"][side]["provenance"][field],
                        f"build provenance differs across shards: {field}")
            for field in ("pg_config_sha256", "pg_config_version", "tool_versions", "source_cargo_config"):
                require(shard["sides"][side]["build"][field] == first["sides"][side]["build"][field],
                        f"build environment differs across shards: {field}")
        require(shard["server"] == first["server"], "server settings differ across shards")
        require(shard["host"] == first["host"], "host CPU, kernel or Docker differs across shards")
    for version in centroid.SUPPORTED_PGVECTOR_VERSIONS:
        images = {(s["image"], s["image_info"].get("vector_so_sha256")) for s in shards
                  if s["coordinates"][0] == version}
        require(len(images) == 1, "image differs across dimensions")
    return {"status": "complete", "kind": "exploratory-centroid-matrix", "release_qualification": False,
            "shards": 6, "repetitions": 24, "cases": 144, "measured_observations": 34560,
            "baseline_commit": first["sides"]["baseline"]["commit"],
            "candidate_commit": first["sides"]["candidate"]["commit"], "harness_commit": first["harness"],
            "payloads_by_shard": [{"pgvector": s["coordinates"][0], "dimensions": s["coordinates"][1],
                                    "baseline": s["sides"]["baseline"]["payload_digest"],
                                    "candidate": s["sides"]["candidate"]["payload_digest"]} for s in shards],
            "limits": ["Earlier attempts and host idleness cannot be established from these shards.",
                       "Runner class is not recorded; matching hardware fields cannot establish it.",
                       "Resource samples are bound to repetition containers, not individual warm cases."]}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shards", type=Path, nargs=6)
    args = parser.parse_args()
    try:
        print(json.dumps(check_matrix(args.shards), indent=2))
    except (OSError, ValueError, TypeError, KeyError) as error:
        parser.exit(1, f"incomplete exploratory matrix: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Run one balanced, source-attested centroid shard on a disposable hosted runner.

This exploratory runner does not produce release qualification. Run one shard
per pgvector version and dimension. It stops on the first failure and retains
partial evidence, including planned but unexecuted repetitions.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import platform
import re
import signal
import subprocess
import sys
import tarfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts import candidate_provenance, release_evidence, run_release_centroid_cost as centroid, run_release_suite
except ModuleNotFoundError:
    import candidate_provenance
    import release_evidence
    import run_release_centroid_cost as centroid
    import run_release_suite

ROOT = Path(__file__).resolve().parents[1]
SHA = re.compile(r"[0-9a-f]{40}\Z")
IMAGE = re.compile(r"sha256:[0-9a-f]{64}\Z")
MARKER = "CENTROID_POST_RESTART_ATTEST_JSON="
ORDER = ("baseline", "candidate", "candidate", "baseline")


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path: Path, value: dict) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with tmp.open("x", encoding="utf-8") as output:
        json.dump(value, output, indent=2, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    os.replace(tmp, path)


def command_output(args: list[str]) -> str:
    return subprocess.run(args, cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()


def image_id(tag: str) -> str:
    value = command_output(["docker", "image", "inspect", tag, "--format", "{{.Id}}"])
    if not IMAGE.fullmatch(value):
        raise ValueError("image did not resolve to an immutable image ID")
    return value


def run_logged(command: list[str], log, *, env: dict | None = None) -> None:
    process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
                               start_new_session=True)
    try:
        result = process.wait()
    except BaseException:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(process.pid, 0)
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        raise
    if result:
        raise subprocess.CalledProcessError(result, command)


def verify_package(package: Path, archive: Path, commit: str, run_id: str, run_attempt: str) -> tuple[dict, str]:
    if not SHA.fullmatch(commit):
        raise ValueError("candidate revision must be a full commit SHA")
    if not run_id.isdecimal() or not run_attempt.isdecimal() or int(run_id) <= 0 or int(run_attempt) <= 0:
        raise ValueError("build run ID and attempt must be positive decimal values")
    provenance = candidate_provenance.verify_provenance(
        package_dir=package, expected_commit=commit, expected_run_id=run_id, expected_run_attempt=run_attempt,
        expected_platform="linux/amd64",
        expected_pg_major=18, required_features=["pg18"], forbidden_features=["pg_test", "e2e-unsafe-test-hooks"],
    )
    archived = release_evidence.archive_payload_manifest(archive)
    identity = run_release_suite.artifact_identity(archive)
    if not isinstance(identity, dict) or identity.get("candidate_commit") != commit:
        raise ValueError("archive candidate identity does not match selected commit")
    if archived["files"] != provenance["files"] or archived["sha256"] != provenance["payload_digest"]:
        raise ValueError("archive payload does not match verified package")
    with archive.open("rb") as data:
        digest = hashlib.file_digest(data, "sha256").hexdigest()
    return provenance, digest


def create_archive(package: Path, archive: Path, commit: str) -> None:
    """Keep the source-built payload in a distinctly exploratory archive."""
    if archive.exists() or archive.is_symlink():
        raise FileExistsError("archive evidence already exists")
    identity = json.dumps({"candidate_commit": commit, "build_kind": "exploratory-source-build",
                           "release_qualification": False}, sort_keys=True).encode()
    with tarfile.open(archive, "x:gz") as output:
        output.add(package / "usr/lib/postgresql/18/lib", arcname="candidate/lib")
        output.add(package / "usr/share/postgresql/18/extension", arcname="candidate/extension")
        info = tarfile.TarInfo("candidate/release-candidate.json")
        info.size = len(identity)
        output.addfile(info, io.BytesIO(identity))


def inspect_common_image(tag: str, version: str, expected_minor: int) -> dict:
    script = ("pg_config --version; "
              "cat /usr/share/postgresql/18/extension/vector.control; "
              "sha256sum /usr/lib/postgresql/18/lib/vector.so")
    output = command_output(["docker", "run", "--rm", "--entrypoint", "sh", tag, "-euc", script])
    pg = re.search(r"PostgreSQL 18\.(\d+)", output)
    vector = re.search(r"(?m)^\s*default_version\s*=\s*'([^']+)'", output)
    binary = re.search(r"(?m)^([0-9a-f]{64})\s+/usr/lib/postgresql/18/lib/vector\.so$", output)
    if not pg or int(pg.group(1)) != expected_minor or not vector or vector.group(1) != version or not binary:
        raise ValueError("common image PostgreSQL or pgvector identity differs from selected builds")
    return {"postgres_minor": int(pg.group(1)), "pgvector_version": version, "vector_so_sha256": binary.group(1),
            "raw": output}


def cleanup_run(run_id: str) -> list[str]:
    filters = ["--filter", "label=com.pgtrickle.test=true", "--filter", "label=com.pgtrickle.suite=full-e2e",
               "--filter", f"label=com.pgtrickle.run-id={run_id}"]
    ids = command_output(["docker", "ps", "-aq", "--no-trunc", *filters]).splitlines()
    if any(not re.fullmatch(r"[0-9a-f]{64}", item) for item in ids):
        raise ValueError("container cleanup returned an invalid ID")
    if ids:
        subprocess.run(["docker", "rm", "-f", *ids], check=True, timeout=30,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if command_output(["docker", "ps", "-aq", "--no-trunc", *filters]):
        raise RuntimeError("owned containers remain after cleanup")
    return ids


def verify_build_record(path: Path, side: dict, harness_commit: str) -> dict:
    build = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(build, dict) or build.get("status") != "built"
        or build.get("kind") != "exploratory-source-build" or build.get("release_qualification") is not False
        or build.get("source_commit") != side["commit"] or build.get("run_id") != side["run_id"]
        or build.get("run_attempt") != side["run_attempt"] or build.get("harness_commit") != harness_commit
        or build.get("payload_digest") != side["payload_digest"]
        or Path(build.get("package", "")).resolve() != Path(side["package"])
        or build.get("pg_config_version") != side["provenance"].get("pg_config", {}).get("version_text")
        or not re.fullmatch(r"[0-9a-f]{64}", str(build.get("pg_config_sha256", "")))
        or not isinstance(build.get("tool_versions"), dict)
        or any(not isinstance(build["tool_versions"].get(tool), str) or not build["tool_versions"][tool]
               for tool in ("rustc", "cargo", "cargo-pgrx"))
        or not isinstance(build.get("source_cargo_config"), dict)
        or any(name not in {"config", "config.toml"} or not isinstance(digest, str)
               or not re.fullmatch(r"[0-9a-f]{64}", digest)
               for name, digest in build["source_cargo_config"].items())
        or not isinstance(build.get("pg_config"), str) or not build["pg_config"]
        or build.get("command") != ["cargo", "pgrx", "package", "--features", "pg18", "--pg-config", build["pg_config"]]
        or not (path.parent / "build.log").is_file()):
        raise ValueError("source build evidence does not bind the selected package and toolchain")
    return build


def validate_observations(records: list, logs: list[Path], side: dict, image: str) -> dict:
    if not isinstance(records, list) or len(records) != 6 + 2 * 4 * 3 * centroid.SAMPLES:
        raise ValueError("unexpected number of startup or cold-restart observations")
    if len(logs) != 2:
        raise ValueError("expected two cold case logs")
    cold_markers = []
    for path in logs:
        per_log = []
        for line in path.read_text(encoding="utf-8").splitlines():
            if MARKER in line:
                per_log.append(json.loads(line.partition(MARKER)[2]))
        if len(per_log) != 4 * 3 * centroid.SAMPLES or len({item.get("container_id") for item in per_log}) != 1:
            raise ValueError("cold case log lacks its own complete container markers")
        cold_markers.extend(per_log)
    expected = {(g, s, n) for g in centroid.GROUP_SHAPES for s in centroid.STRATEGIES for n in range(centroid.SAMPLES)}
    groups: dict[str, set] = {}
    for marker in cold_markers:
        if not isinstance(marker, dict):
            raise ValueError("invalid cold sample marker")
        key = (marker.get("group_shape"), marker.get("strategy"), marker.get("sample"))
        container = marker.get("container_id")
        if (not isinstance(container, str) or type(marker.get("sample")) is not int
            or not isinstance(marker.get("group_shape"), str) or not isinstance(marker.get("strategy"), str)
            or key not in expected):
            raise ValueError("invalid cold sample marker identity")
        if key in groups.setdefault(container, set()):
            raise ValueError("duplicate cold sample marker")
        groups[container].add(key)
    if len(groups) != 2 or any(keys != expected for keys in groups.values()):
        raise ValueError("missing cold sample markers")
    by_container: dict[str, list] = {}
    server_configs = set()
    for record in records:
        if not isinstance(record, dict) or not isinstance(record.get("server"), dict):
            raise ValueError("invalid installation observation")
        server = record["server"]
        cid = server.get("container_id")
        if (not isinstance(cid, str) or not re.fullmatch(r"[0-9a-f]{64}", cid)
            or record.get("candidate_commit") != side["commit"]
            or record.get("artifact_digest") != side["archive_sha256"]
            or record.get("build_kind") != "exploratory-source-build"
            or record.get("platform") != "linux-amd64"
            or record.get("payload_digest") != side["payload_digest"]
            or record.get("installed_payload_digest") != side["payload_digest"]
            or record.get("candidate_files") != record.get("installed_files")
            or record.get("candidate_files") != side["provenance"]["files"]
            or record.get("image") != {"expected": image, "observed": image}):
            raise ValueError("installation observation does not match selected package or image")
        settings = server.get("settings")
        if (not isinstance(settings, dict) or settings.get("fsync") != "on" or settings.get("full_page_writes") != "on"
            or settings.get("synchronous_commit") != "on"):
            raise ValueError("installation observation lacks required durability settings")
        if not isinstance(server.get("server_version"), str) or not server["server_version"].startswith("18."):
            raise ValueError("installation observation has an unexpected PostgreSQL version")
        server_configs.add(json.dumps({"version": server["server_version"], "settings": settings}, sort_keys=True))
        by_container.setdefault(cid, []).append(record)
    if len(by_container) != 6 or set(groups) - set(by_container):
        raise ValueError("unexpected set of case containers")
    for cid, items in by_container.items():
        if "restart_check" in items[0]:
            raise ValueError("case container lacks initial observation")
        if cid in groups:
            if len(items) != 1 + len(expected) or any(
                item.get("restart_check", {}).get("status") != "passed" for item in items[1:]
            ):
                raise ValueError("cold case lacks successful post-restart observations")
        elif len(items) != 1:
            raise ValueError("unexpected observation for warm case")
    if len(server_configs) != 1:
        raise ValueError("PostgreSQL settings changed between case containers")
    return json.loads(server_configs.pop())


def validate_cases(measurement: dict, dimension: int, version: str) -> list[Path]:
    if measurement.get("status") != "complete" or not isinstance(measurement.get("cases"), list):
        raise ValueError("centroid runner did not complete")
    expected = {(rows, cache, concurrent) for rows in centroid.REWRITES for cache, concurrent in centroid.MODES}
    seen = set()
    cold_logs = []
    for case in measurement["cases"]:
        if not isinstance(case, dict):
            raise ValueError("centroid case must be an object")
        key = (case.get("changed_rows_per_round"), case.get("cache_mode"), case.get("concurrent_writer"))
        if (type(key[0]) is not int or not isinstance(key[1], str) or type(key[2]) is not bool
            or key not in expected or key in seen or case.get("dimensions") != dimension):
            raise ValueError("centroid runner has duplicate or unexpected cases")
        report = case.get("measurement")
        centroid.validate_measurement(report, dimension, *key)
        if report.get("pgvector") != version:
            raise ValueError("centroid case used a different pgvector version")
        if key[1] == "cold":
            path = (ROOT / case["test_log"]).resolve()
            if not path.is_relative_to(ROOT / "target"):
                raise ValueError("centroid log path is outside target")
            cold_logs.append(path)
        seen.add(key)
    if seen != expected:
        raise ValueError("centroid runner did not complete all six cases")
    return cold_logs


def verify_unchanged(side: dict) -> None:
    provenance, digest = verify_package(Path(side["package"]), Path(side["archive"]), side["commit"],
                                        side["run_id"], side["run_attempt"])
    if provenance != side["provenance"] or digest != side["archive_sha256"]:
        raise ValueError("package or archive changed since preparation")


def case_progress(directory: Path, dimension: int) -> list[dict]:
    report_path, log_path = directory / "measurement.json", directory / "runner.log"
    report = json.loads(report_path.read_text()) if report_path.exists() else {}
    if not isinstance(report, dict) or not isinstance(report.get("cases", []), list):
        raise ValueError("invalid partial centroid report")
    completed = {(x.get("changed_rows_per_round"), x.get("cache_mode"), x.get("concurrent_writer"))
                 for x in report.get("cases", []) if isinstance(x, dict)}
    started = set()
    if log_path.exists():
        pattern = r"=== Exact-package centroid cost: (\d+) dimensions, (\d+) changed rows, (warm|cold) cache, (serial|concurrent) writer ==="
        for dim, rows, cache, writer in re.findall(pattern, log_path.read_text(encoding="utf-8")):
            if int(dim) == dimension:
                started.add((int(rows), cache, writer == "concurrent"))
    return [{"changed_rows": rows, "cache_mode": cache, "concurrent_writer": writer,
             "status": "complete" if (rows, cache, writer) in completed else
                       "failed_or_interrupted" if (rows, cache, writer) in started else "not_run"}
            for rows in centroid.REWRITES for cache, writer in centroid.MODES]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for side in ("baseline", "candidate"):
        parser.add_argument(f"--{side}-source", type=Path, required=True)
        parser.add_argument(f"--{side}-commit", required=True)
    parser.add_argument("--pg-config", type=Path, required=True)
    parser.add_argument("--image-tag", required=True, help="Common local image tag used with both package overlays")
    parser.add_argument("--pgvector", required=True, choices=centroid.SUPPORTED_PGVECTOR_VERSIONS)
    parser.add_argument("--dimensions", required=True, type=int, choices=centroid.DIMENSIONS)
    parser.add_argument("--harness-commit", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.output.is_symlink():
        raise ValueError("output directory cannot be a symlink")
    out = args.output.resolve()
    if not out.is_relative_to(ROOT / "target") or out == ROOT / "target":
        raise ValueError("output must be a new directory under target")
    out.mkdir(parents=True, exist_ok=False)
    state = {"status": "running", "kind": "exploratory-centroid-pair", "release_qualification": False,
             "dimensions": args.dimensions, "pgvector": args.pgvector, "started_at_utc": stamp(),
             "order": [{"side": name, "status": "not_run",
                        "cases": [{"changed_rows": rows, "cache_mode": cache, "concurrent_writer": writer,
                                   "status": "not_run"}
                                  for rows in centroid.REWRITES for cache, writer in centroid.MODES]}
                       for name in ORDER]}
    atomic_json(out / "status.json", state)
    previous_term = signal.getsignal(signal.SIGTERM)
    def interrupted(_signum, _frame):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise InterruptedError("received SIGTERM")
    signal.signal(signal.SIGTERM, interrupted)
    try:
        if (os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
            or platform.system() != "Linux" or platform.machine() not in ("x86_64", "amd64")):
            raise ValueError("cold measurements require a native disposable hosted Linux x86-64 runner")
        if not SHA.fullmatch(args.harness_commit) or command_output(["git", "rev-parse", "HEAD"]) != args.harness_commit:
            raise ValueError("harness commit does not match checkout")
        if command_output(["git", "status", "--porcelain", "--untracked-files=all"]):
            raise ValueError("harness checkout must be clean")
        if command_output(["docker", "ps", "-q"]):
            raise ValueError("runner has active containers")
        if command_output(["docker", "info", "--format", "{{.Architecture}}"]) not in ("x86_64", "amd64"):
            raise ValueError("Docker daemon is not running natively on x86-64")
        subprocess.run(["sudo", "-n", "true"], check=True)
        for name, cmd in (("host-uname.txt", ["uname", "-a"]), ("host-cpu.txt", ["lscpu"]),
                          ("docker-architecture.txt", ["docker", "info", "--format", "{{.Architecture}}"]),
                          ("docker-version.txt", ["docker", "version", "--format", "{{.Server.Version}}"])):
            (out / name).write_text(command_output(cmd) + "\n", encoding="utf-8")
        if args.baseline_commit == args.candidate_commit or args.baseline_source.resolve() == args.candidate_source.resolve():
            raise ValueError("baseline and candidate require distinct source checkouts and commits")
        sides = {}
        state["builds"] = {side: {"status": "not_run"} for side in ("baseline", "candidate")}
        atomic_json(out / "status.json", state)
        for side in ("baseline", "candidate"):
            source = getattr(args, f"{side}_source").resolve()
            commit = getattr(args, f"{side}_commit")
            run_id, run_attempt = os.environ.get("GITHUB_RUN_ID", ""), os.environ.get("GITHUB_RUN_ATTEMPT", "")
            build_dir = out / f"{side}-build"
            build = state["builds"][side]
            build.update(status="running", started_at_utc=stamp(), source=str(source), commit=commit)
            build_started = time.monotonic()
            atomic_json(out / "status.json", state)
            try:
                build_cmd = [sys.executable, "scripts/build_exploratory_package.py", "--source", str(source),
                             "--commit", commit, "--pg-config", str(args.pg_config.resolve()),
                             "--harness-commit", args.harness_commit, "--output", str(build_dir)]
                with (out / f"{side}-builder-driver.log").open("x", encoding="utf-8") as log:
                    run_logged(build_cmd, log)
                build["status"] = "built"
            except BaseException as error:
                build.update(status="failed", error=f"{type(error).__name__}: {error}")
                raise
            finally:
                build.update(elapsed_seconds=time.monotonic() - build_started, completed_at_utc=stamp())
                atomic_json(out / "status.json", state)
            build_path = build_dir / "status.json"
            generated = json.loads(build_path.read_text(encoding="utf-8"))
            package = Path(generated["package"]).resolve()
            candidate_provenance.verify_provenance(
                package_dir=package, expected_commit=commit, expected_run_id=run_id, expected_run_attempt=run_attempt,
                expected_platform="linux/amd64", expected_pg_major=18, required_features=["pg18"],
                forbidden_features=["pg_test", "e2e-unsafe-test-hooks"])
            archive = build_dir / "exploratory-package.tar.gz"
            create_archive(package, archive, commit)
            provenance, archive_sha = verify_package(package, archive, commit, run_id, run_attempt)
            sides[side] = {"commit": commit, "package": str(package), "archive": str(archive),
                           "run_id": run_id, "run_attempt": run_attempt,
                           "archive_sha256": archive_sha, "payload_digest": provenance["payload_digest"],
                           "provenance": provenance}
            build = verify_build_record(build_path, sides[side], args.harness_commit)
            sides[side]["build"] = build
        for field in ("pg_config", "features", "cargo_profile", "instrumentation", "platform"):
            if sides["baseline"]["provenance"].get(field) != sides["candidate"]["provenance"].get(field):
                raise ValueError(f"package builds differ in {field}")
        for field in ("pg_config_sha256", "pg_config_version", "tool_versions", "command", "source_cargo_config"):
            if sides["baseline"]["build"].get(field) != sides["candidate"]["build"].get(field):
                raise ValueError(f"source builds differ in {field}")
        immutable_image = image_id(args.image_tag)
        image_verification = inspect_common_image(args.image_tag, args.pgvector,
                                                  sides["baseline"]["provenance"]["pg_config"]["minor"])
        if image_id(args.image_tag) != immutable_image:
            raise ValueError("image tag changed during verification")
        state.update(sides=sides, image_tag=args.image_tag, image_id=immutable_image,
                     image_verification=image_verification, harness_commit=args.harness_commit)
        atomic_json(out / "status.json", state)
        with (out / "build.log").open("x", encoding="utf-8") as log:
            run_logged(["cargo", "test", "--features", "pg18", "--test", "e2e_bench_tests", "--no-run"], log)
        previous_server_config = None
        for index, entry in enumerate(state["order"]):
            side = sides[entry["side"]]
            case = out / f"{index + 1}-{entry['side']}"
            case.mkdir()
            run_id = "centroid-pair-" + uuid.uuid4().hex
            entry.update(status="running", started_at_utc=stamp(), test_run_id=run_id)
            start = time.monotonic()
            atomic_json(out / "status.json", state)
            try:
                if command_output(["docker", "ps", "-q"]) or image_id(args.image_tag) != immutable_image:
                    raise ValueError("runner has active containers or image tag changed")
                verify_unchanged(side)
                env = {k: v for k, v in os.environ.items()
                       if not k.startswith(("PGT_", "PGS_", "PGVECTOR_"))
                       and k not in {"PGOPTIONS", "PGDATABASE", "PGUSER", "PGHOST", "PGPORT", "PGSERVICE",
                                     "PGSERVICEFILE", "PGPASSFILE"}}
                env.update(PGT_EXTENSION_DIR=side["package"], PGT_RELEASE_CANDIDATE_COMMIT=side["commit"],
                           PGT_RELEASE_ARTIFACT_SHA256=side["archive_sha256"], PGS_E2E_IMAGE=args.image_tag,
                           PGT_RELEASE_BUILD_KIND="exploratory-source-build", PGT_RELEASE_PLATFORM="linux-amd64",
                           PGT_RELEASE_EXPECTED_IMAGE_ID=immutable_image, PGT_CENTROID_POST_RESTART_ATTEST="1",
                           PGT_E2E_RUN_ID=run_id,
                           PGT_RELEASE_ATTESTATION_PATH=str(case / "installation.json"),
                           PGS_RELEASE_MEASUREMENT_JSON=str(case / "measurement.json"),
                           PGVECTOR_EXPECTED_VERSION=args.pgvector, PGT_RELEASE_NEXTEST_RETRIES="0", NEXTEST_RETRIES="0")
                cmd = [sys.executable, "scripts/run_release_centroid_cost.py", "--shard-id", f"pair-{index}",
                       "--dimensions", str(args.dimensions), "--rewrites", "1", "2500",
                       "--modes", "warm:serial", "cold:serial", "warm:concurrent"]
                with (case / "runner.log").open("x", encoding="utf-8") as log:
                    run_logged(cmd, log, env=env)
                measurement = json.loads((case / "measurement.json").read_text())
                if (measurement.get("candidate_commit") != side["commit"]
                    or measurement.get("artifact_sha256") != side["archive_sha256"]
                    or measurement.get("pgvector_version") != args.pgvector):
                    raise ValueError("measurement identity does not match the selected package")
                logs = validate_cases(measurement, args.dimensions, args.pgvector)
                records = json.loads((case / "installation.json").read_text())
                server_config = validate_observations(records, logs, side, immutable_image)
                if previous_server_config is not None and server_config != previous_server_config:
                    raise ValueError("PostgreSQL version or settings differ between repetitions")
                if any(not item["measurement"].get("postgres", "").startswith("PostgreSQL " + server_config["version"])
                       for item in measurement["cases"]):
                    raise ValueError("case PostgreSQL version differs from installed server observation")
                previous_server_config = server_config
                if image_id(args.image_tag) != immutable_image:
                    raise ValueError("image tag changed during measurement")
                verify_unchanged(side)
                if (command_output(["docker", "ps", "-q"])
                    or command_output(["git", "rev-parse", "HEAD"]) != args.harness_commit
                    or command_output(["git", "status", "--porcelain", "--untracked-files=all"])):
                    raise ValueError("runner has active containers or harness changed during measurement")
                entry["status"] = "complete"
            except BaseException as error:
                entry.update(status="failed", error=f"{type(error).__name__}: {error}")
                try:
                    entry["cleanup_removed_containers"] = cleanup_run(run_id)
                except BaseException as cleanup_error:
                    entry["cleanup_error"] = f"{type(cleanup_error).__name__}: {cleanup_error}"
                raise
            finally:
                entry.update(elapsed_seconds=time.monotonic() - start, completed_at_utc=stamp())
                try:
                    entry["cases"] = case_progress(case, args.dimensions)
                except (OSError, TypeError, ValueError, json.JSONDecodeError) as error:
                    entry["case_progress_error"] = f"{type(error).__name__}: {error}"
                atomic_json(out / "status.json", state)
        state["status"] = "complete"
        return 0
    except BaseException as error:
        state.update(status="failed", error=f"{type(error).__name__}: {error}", completed_at_utc=stamp())
        raise
    finally:
        atomic_json(out / "status.json", state)
        signal.signal(signal.SIGTERM, previous_term)


if __name__ == "__main__":
    raise SystemExit(main())

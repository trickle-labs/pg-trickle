import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import check_exploratory_centroid_matrix as checker


class MatrixTests(unittest.TestCase):
    def shard(self, version, dimension):
        side = lambda commit: {"commit": commit, "payload_digest": commit,
                               "provenance": {k: "same" for k in
                                              ("pg_config", "features", "cargo_profile", "instrumentation", "platform")},
                               "build": {k: "same" for k in
                                         ("pg_config_sha256", "pg_config_version", "tool_versions", "source_cargo_config")}}
        return {"coordinates": (version, dimension), "harness": "c" * 40,
                "sides": {"baseline": side("a" * 40), "candidate": side("b" * 40)},
                "image": version, "image_info": {"vector_so_sha256": version}, "server": "same", "host": "same"}

    def test_complete_matrix_and_missing_duplicate_coordinate(self):
        shards = [self.shard(v, d) for v in checker.centroid.SUPPORTED_PGVECTOR_VERSIONS
                  for d in checker.centroid.DIMENSIONS]
        roots = [Path(f"/tmp/matrix-{i}") for i in range(6)]
        with patch.object(checker, "check_shard", side_effect=shards):
            self.assertEqual(checker.check_matrix(roots)["measured_observations"], 34560)
        shards[-1] = shards[0]
        with patch.object(checker, "check_shard", side_effect=shards), self.assertRaises(ValueError):
            checker.check_matrix(roots)
        shards[1] = self.shard(*shards[1]["coordinates"])
        shards[1]["host"] = "different"
        with patch.object(checker, "check_shard", side_effect=shards), self.assertRaises(ValueError):
            checker.check_matrix(roots)
        shards[1] = self.shard(*shards[1]["coordinates"])
        shards[1]["sides"]["baseline"]["payload_digest"] = "different"
        with patch.object(checker, "check_shard", side_effect=shards), self.assertRaises(ValueError):
            checker.check_matrix(roots)

    def test_source_or_image_changes_are_rejected(self):
        shards = [self.shard(v, d) for v in checker.centroid.SUPPORTED_PGVECTOR_VERSIONS
                  for d in checker.centroid.DIMENSIONS]
        roots = [Path(f"/tmp/matrix-{i}") for i in range(6)]
        shards[1]["sides"]["candidate"]["commit"] = "d" * 40
        with patch.object(checker, "check_shard", side_effect=shards), self.assertRaises(ValueError):
            checker.check_matrix(roots)
        shards[1] = self.shard(*shards[1]["coordinates"])
        shards[1]["image"] = "different"
        with patch.object(checker, "check_shard", side_effect=shards), self.assertRaises(ValueError):
            checker.check_matrix(roots)

    def test_missing_and_symlinked_artifacts_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaises(ValueError):
                checker.file_at(root, "missing")
            (root / "real").write_text("x")
            (root / "link").symlink_to(root / "real")
            with self.assertRaises(ValueError):
                checker.file_at(root, "link")
            with self.assertRaises(ValueError):
                checker.file_at(root, "..", "real")

    def test_incomplete_shard_fails_before_reading_payload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "status.json").write_text('{"status":"failed"}')
            with self.assertRaises(ValueError):
                checker.check_shard(root)

    def test_shard_checks_every_repetition_and_raw_case(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def write(path, value):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(value) if not isinstance(value, str) else value)
            payload = "f" * 64
            archive_hash = hashlib.sha256(b"archive").hexdigest()
            sides = {}
            for label, commit in (("baseline", "a" * 40), ("candidate", "b" * 40)):
                build = {"status": "built", "kind": "exploratory-source-build", "release_qualification": False,
                         "source_commit": commit, "harness_commit": "c" * 40, "run_id": "1", "run_attempt": "1",
                         "payload_digest": payload, **{k: "same" for k in
                         ("pg_config_sha256", "pg_config_version", "tool_versions", "command", "source_cargo_config")}}
                prov = {"candidate_commit": commit, "run_id": "1", "run_attempt": "1", "payload_digest": payload,
                        "files": [], "platform": "linux/amd64", "cargo_profile": "release", "instrumentation": "none",
                        "features": ["pg18"], "pg_config": "same"}
                sides[label] = {"commit": commit, "run_id": "1", "run_attempt": "1", "payload_digest": payload,
                                "archive_sha256": archive_hash, "provenance": prov, "build": build}
                write(root / f"{label}-build/status.json", build)
                write(root / f"{label}-build/build.log", "log")
                write(root / f"{label}-builder-driver.log", "log")
                write(root / f"{label}-build/exploratory-package.tar.gz", "archive")
            for name in ("host-uname.txt", "host-cpu.txt", "docker-architecture.txt", "docker-version.txt", "build.log"):
                write(root / name, "evidence")
            write(root / "host-uname.txt", "Linux host 6.1.0 build x86_64 GNU/Linux")
            write(root / "host-cpu.txt", "Architecture: x86_64\nCPU(s): 4\nVendor ID: GenuineIntel\nModel name: Test CPU\n"
                  "Thread(s) per core: 2\nCore(s) per socket: 2\nSocket(s): 1\n")
            write(root / "docker-architecture.txt", "x86_64")
            report = {"pgvector": "0.8.7", "postgres": "PostgreSQL 18.6"}
            order = []
            for index, label in enumerate(checker.pair.ORDER):
                case_dir = f"{index + 1}-{label}"
                cid = str(index + 1) * 64
                cases = []
                for rows in checker.centroid.REWRITES:
                    for mode, concurrent in checker.centroid.MODES:
                        writer = "concurrent" if concurrent else "serial"
                        stem = f"centroid-cost-{mode}-{writer}-384-batch-{rows}"
                        write(root / case_dir / (stem + ".log"), "raw")
                        write(root / case_dir / (stem + "-docker-stats.jsonl"), json.dumps({
                            "stats": json.dumps({"CPUPerc": "1%", "MemUsage": "1MiB / 2MiB"}),
                            "error": None, "container_id": cid[:12]}) + "\n")
                        cases.append({"changed_rows_per_round": rows, "cache_mode": mode, "concurrent_writer": concurrent,
                                      "dimensions": 384, "measurement": report, "resource_samples": 1,
                                      "test_log": f"target/attempt/{case_dir}/{stem}.log",
                                      "resource_file": f"target/attempt/{case_dir}/{stem}-docker-stats.jsonl"})
                write(root / case_dir / "measurement.json", {"status": "complete", "candidate_commit": sides[label]["commit"],
                      "artifact_sha256": archive_hash, "pgvector_version": "0.8.7", "cases": cases})
                write(root / case_dir / "installation.json", [{"server": {"container_id": cid}}])
                write(root / case_dir / "runner.log", "log")
                order.append({"side": label, "status": "complete", "test_run_id": "centroid-pair-" + str(index) * 32,
                              "started_at_utc": f"2026-01-01T0{index}:00:00+00:00",
                              "completed_at_utc": f"2026-01-01T0{index}:30:00+00:00"})
            write(root / "status.json", {"status": "complete", "kind": "exploratory-centroid-pair",
                  "release_qualification": False, "pgvector": "0.8.7", "dimensions": 384,
                  "harness_commit": "c" * 40, "sides": sides, "image_id": "sha256:" + "e" * 64,
                  "image_verification": {"pgvector_version": "0.8.7", "vector_so_sha256": "d" * 64}, "order": order})
            def identity(path):
                label = path.parent.name.removesuffix("-build")
                return {"candidate_commit": sides[label]["commit"], "build_kind": "exploratory-source-build",
                        "release_qualification": False}
            with (patch.object(checker.release_evidence, "archive_payload_manifest", return_value={"files": [], "sha256": payload}),
                  patch.object(checker.release_evidence, "archive_identity", side_effect=identity),
                  patch.object(checker.centroid, "validate_measurement"),
                  patch.object(checker.centroid, "parse_measurement", return_value=report),
                  patch.object(checker.pair, "validate_observations", return_value={"version": "18.6"})):
                self.assertEqual(checker.check_shard(root)["coordinates"], ("0.8.7", 384))
                with patch.object(checker.pair, "validate_observations", return_value={"version": "18.5"}):
                    with self.assertRaisesRegex(ValueError, "PostgreSQL versions differ"):
                        checker.check_shard(root)
                stats = root / "1-baseline/centroid-cost-warm-serial-384-batch-1-docker-stats.jsonl"
                original = stats.read_text()
                stats.write_text(json.dumps({"stats": "", "error": None, "container_id": "1" * 12}) + "\n")
                with self.assertRaises(ValueError):
                    checker.check_shard(root)
                stats.write_text(json.dumps({"stats": json.dumps({"CPUPerc": "1%", "MemUsage": "1MiB"}),
                                             "error": None, "container_id": "f" * 12}) + "\n")
                with self.assertRaisesRegex(ValueError, "attested container"):
                    checker.check_shard(root)
                stats.write_text(original)
                broken = root / "4-baseline/centroid-cost-warm-serial-384-batch-1.log"
                broken.unlink()
                with self.assertRaises(ValueError):
                    checker.check_shard(root)


if __name__ == "__main__":
    unittest.main()

"""Fail-closed controls for verified historical evidence retrieval."""

import hashlib
import io
import json
import subprocess
import tarfile
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

from scripts import fetch_evidence_archive as fetch


class Response(io.BytesIO):
    status = 200

    def geturl(self):
        return "https://github.com/org/repo/releases/download/evidence-v1/archive.tar.gz"


def archive_bytes(content=b"original evidence", archive_id="archive-a", source_revision="a" * 40):
    name = "fixture/evidence.txt"
    file_record = {
        "path": name,
        "size_bytes": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
        "mode": "0o644",
    }
    embedded = {
        "archive_id": archive_id,
        "source_revision": source_revision,
        "original_paths": ["fixture"],
        "file_count": 1,
        "uncompressed_bytes": len(content),
        "files": [file_record],
    }
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for path, data in ((name, content), ("EVIDENCE.json", json.dumps(embedded).encode())):
            info = tarfile.TarInfo(path)
            info.size = len(data)
            info.mode = 0o644
            tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


def manifest_for(data, *, archive_id="archive-a", source_revision="a" * 40):
    record = {
        "archive_id": archive_id,
        "asset": "archive.tar.gz",
        "download_url": "https://github.com/org/repo/releases/download/evidence-v1/archive.tar.gz",
        "archive_size_bytes": len(data),
        "archive_sha256": hashlib.sha256(data).hexdigest(),
        "source_revision": source_revision,
        "original_paths": ["fixture"],
        "file_count": 1,
        "uncompressed_bytes": len(b"original evidence"),
        "files": [{
            "path": "fixture/evidence.txt",
            "size_bytes": len(b"original evidence"),
            "sha256": hashlib.sha256(b"original evidence").hexdigest(),
            "mode": "0o644",
        }],
        "provenance_sources": ["fixture/evidence.txt"],
    }
    return {
        "schema_version": 1,
        "repository": "org/repo",
        "release_tag": "evidence-v1",
        "archives": [record],
    }


def nested_archive_bytes(member_name, content):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        info = tarfile.TarInfo(member_name)
        info.size = len(content)
        info.mode = 0o644
        tar.addfile(info, io.BytesIO(content))
    return buffer.getvalue()


class FetchEvidenceArchiveTests(unittest.TestCase):
    def fetch(self, data, manifest, directory):
        with patch.object(fetch.urllib.request, "urlopen", return_value=Response(data)):
            return fetch.fetch_and_extract(manifest, "archive-a", Path(directory) / "evidence")

    def rejected(self, data, manifest, pattern):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(fetch.EvidenceArchiveError, pattern):
                self.fetch(data, manifest, directory)

    def test_valid_archive_is_extracted(self):
        data = archive_bytes()
        with tempfile.TemporaryDirectory() as directory:
            root = self.fetch(data, manifest_for(data), directory)
            self.assertEqual((root / "fixture/evidence.txt").read_bytes(), b"original evidence")

    def test_missing_archive_fails_closed(self):
        data = archive_bytes()
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(fetch.urllib.request, "urlopen", side_effect=urllib.error.HTTPError(
                "https://github.com/org/repo/archive.tar.gz", 404, "missing", {}, None
            )):
                with self.assertRaisesRegex(fetch.EvidenceArchiveError, "archive is missing"):
                    fetch.fetch_and_extract(manifest_for(data), "archive-a", Path(directory) / "evidence")

    def test_unavailable_storage_fails_closed(self):
        data = archive_bytes()
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(fetch.urllib.request, "urlopen", side_effect=urllib.error.URLError("offline")):
                with self.assertRaisesRegex(fetch.EvidenceArchiveError, "storage unavailable"):
                    fetch.fetch_and_extract(manifest_for(data), "archive-a", Path(directory) / "evidence")

    def test_truncated_download_fails_closed(self):
        data = archive_bytes()
        manifest = manifest_for(data)
        manifest["archives"][0]["archive_size_bytes"] += 1
        self.rejected(data, manifest, "truncated archive")

    def test_corrupted_tar_fails_closed(self):
        data = b"not a gzip tar archive"
        self.rejected(data, manifest_for(data), "invalid or corrupted tar.gz")

    def test_incorrect_checksum_fails_closed(self):
        data = archive_bytes()
        manifest = manifest_for(data)
        manifest["archives"][0]["archive_sha256"] = "0" * 64
        self.rejected(data, manifest, "SHA-256")

    def test_substituted_archive_identity_fails_closed(self):
        data = archive_bytes(archive_id="archive-b")
        self.rejected(data, manifest_for(data), "provenance does not match")

    def test_incorrect_source_provenance_fails_closed(self):
        data = archive_bytes(source_revision="b" * 40)
        self.rejected(data, manifest_for(data), "provenance does not match")

    def test_missing_required_s1_files_fails_closed(self):
        archive_id = "s1-historical-arm64-1191-v1"
        data = archive_bytes(archive_id=archive_id)
        manifest = manifest_for(data, archive_id=archive_id)
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(fetch.urllib.request, "urlopen", return_value=Response(data)):
                with self.assertRaisesRegex(fetch.EvidenceArchiveError, "S1 archive is missing required files"):
                    fetch.fetch_and_extract(manifest, archive_id, Path(directory) / "evidence")

    def test_unsafe_tar_paths_are_rejected(self):
        with self.assertRaisesRegex(fetch.EvidenceArchiveError, "unsafe archive path"):
            fetch._safe_member_path("../outside")

    def test_nested_archive_is_safely_extracted(self):
        with tempfile.TemporaryDirectory() as directory:
            archive = Path(directory) / "runs.tar.gz"
            archive.write_bytes(nested_archive_bytes("control-300/summary.json", b"verified"))
            root = fetch.extract_safe_archive(archive, Path(directory) / "runs")
            self.assertEqual((root / "control-300/summary.json").read_bytes(), b"verified")

    def test_nested_archive_traversal_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            archive = Path(directory) / "runs.tar.gz"
            archive.write_bytes(nested_archive_bytes("../outside.txt", b"escape"))
            destination = Path(directory) / "runs"
            with self.assertRaisesRegex(fetch.EvidenceArchiveError, "unsafe archive path"):
                fetch.extract_safe_archive(archive, destination)
            self.assertFalse((Path(directory) / "outside.txt").exists())
            self.assertFalse(destination.exists())

    def test_s1_workflow_uses_safe_extractor_for_nested_archive(self):
        repo = Path(__file__).resolve().parents[1]
        workflow = (repo / ".github/workflows/s1-qualification.yml").read_text(encoding="utf-8")
        self.assertIn('--extract-archive "$evidence/runs.tar.gz"', workflow)
        self.assertNotIn('tar -xzf "$evidence/runs.tar.gz"', workflow)

    def test_out_of_archive_provenance_must_exist_in_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            fetch._verify_provenance(Path(directory), {
                "original_paths": ["fixture"],
                "provenance_sources": ["scripts/fetch_evidence_archive.py"],
            })

    def test_generated_benchmark_evidence_stays_out_of_git(self):
        repo = Path(__file__).resolve().parents[1]
        paths = subprocess.check_output(["git", "ls-files", "-z"], cwd=repo).decode().split("\0")
        retained_pgvector_sources = (".md", ".py", ".rs", ".sql", ".sh", ".toml", ".yml", ".yaml")
        retained_pgvector_evidence = {
            "benchmarks/pgvector/results/2026-12-12-pgvector-1.0.0-qualification-amd64/provenance.json",
            "benchmarks/pgvector/results/2026-11-09-centroid-drift-arm64/hosted-amd64-package.sha256",
            "benchmarks/pgvector/results/2026-11-09-centroid-hosted-amd64/1536-package.sha256",
            "benchmarks/pgvector/results/2026-11-09-centroid-hosted-amd64/384-package.sha256",
            "benchmarks/pgvector/results/2026-11-09-centroid-hosted-amd64/768-package.sha256",
        }
        retained_partition_fixtures = {
            "benchmarks/partition-retention/results/2026-11-17-pg18-linux-amd64-maintenance-delete.json",
            "benchmarks/partition-retention/results/2026-11-17-pg18-linux-amd64-maintenance-prune-after.json",
            "benchmarks/partition-retention/results/2026-11-17-pg18-macos-join-flags-before.json",
            "benchmarks/partition-retention/results/2026-11-17-pg18-macos-multiset-after.json",
            "benchmarks/partition-retention/results/2026-11-17-pg18-macos-operator-cost-before-100m.json",
            "benchmarks/partition-retention/results/2026-11-17-pg18-macos-operator-cost-fixed.json",
            "benchmarks/partition-retention/results/2026-11-17-pg18-macos-output-prune-after.json",
            "benchmarks/partition-retention/results/2026-11-17-pg18-macos-output-prune-before.json",
        }
        violations = []
        for name in filter(None, paths):
            if not (repo / name).is_file():
                continue
            if name.startswith("benchmarks/pgvector/results/"):
                if name not in retained_pgvector_evidence \
                        and not name.startswith("benchmarks/pgvector/results/2026-11-08-main-merge-arm64/") \
                        and not name.endswith(retained_pgvector_sources):
                    violations.append(name)
            elif name.startswith("benchmarks/partition-retention/results/") \
                    and name not in retained_partition_fixtures:
                violations.append(name)
            elif name.startswith("benchmarks/s1/qualification/local-arm64-1191") \
                    and name != "benchmarks/s1/qualification/local-arm64-1191/qualification.json":
                violations.append(name)
            elif name.startswith("benchmarks/v0.109.0-diff-operator-criterion/") \
                    and name.endswith("-criterion-estimates.tar.gz"):
                violations.append(name)
        self.assertEqual(violations, [], "generated benchmark evidence was re-added to Git")


if __name__ == "__main__":
    unittest.main()

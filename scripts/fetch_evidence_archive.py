#!/usr/bin/env python3
"""Fetch a pinned evidence archive, verify its contents, and extract safely."""

from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import os
import shutil
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
from pathlib import Path, PurePosixPath


class EvidenceArchiveError(ValueError):
    """The archive could not be verified against its checked-in manifest."""


S1_REQUIRED_FILES = (
    "benchmarks/s1/qualification/local-arm64-1191/qualification.json",
    "benchmarks/s1/qualification/local-arm64-1191/runs.tar.gz",
    "benchmarks/s1/qualification/local-arm64-1191/SHA256SUMS",
    "benchmarks/s1/qualification/local-arm64-1191/build-evidence/compiled-inputs.sha256",
    "benchmarks/s1/qualification/local-arm64-1191-5877838/qualification.json",
    "benchmarks/s1/qualification/local-arm64-1191-5877838/runs.tar.gz",
    "benchmarks/s1/qualification/local-arm64-1191-5877838/SHA256SUMS",
)


def _sha256(stream) -> str:
    digest = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(chunk)
    return digest.hexdigest()


def _safe_member_path(name: str) -> PurePosixPath:
    if "\\" in name or name.startswith("/"):
        raise EvidenceArchiveError(f"unsafe archive path: {name!r}")
    path = PurePosixPath(name)
    if not path.parts or ".." in path.parts or "." in path.parts or path.as_posix() != name.rstrip("/"):
        raise EvidenceArchiveError(f"unsafe archive path: {name!r}")
    return path


def _validate_manifest(manifest: dict, archive_id: str) -> dict:
    if manifest.get("schema_version") != 1:
        raise EvidenceArchiveError("unsupported evidence manifest schema")
    repository = manifest.get("repository")
    release_tag = manifest.get("release_tag")
    if not isinstance(repository, str) or not isinstance(release_tag, str):
        raise EvidenceArchiveError("manifest is missing repository or release tag")
    matches = [a for a in manifest.get("archives", []) if a.get("archive_id") == archive_id]
    if len(matches) != 1:
        raise EvidenceArchiveError(f"expected one archive record for {archive_id!r}")
    record = matches[0]
    asset = record.get("asset")
    expected_url = f"https://github.com/{repository}/releases/download/{release_tag}/{asset}"
    if not asset or "/" in asset or record.get("download_url") != expected_url:
        raise EvidenceArchiveError("archive URL does not match the pinned repository, tag, and asset")
    if not isinstance(record.get("archive_size_bytes"), int) or record["archive_size_bytes"] < 1:
        raise EvidenceArchiveError("archive size is missing or invalid")
    digest = record.get("archive_sha256", "")
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise EvidenceArchiveError("archive SHA-256 is missing or invalid")
    return record


def _download(url: str, destination: Path, expected_size: int, expected_sha256: str) -> None:
    try:
        response = urllib.request.urlopen(url, timeout=60)
    except urllib.error.HTTPError as error:
        error.close()
        if error.code == 404:
            raise EvidenceArchiveError("evidence archive is missing (HTTP 404)") from error
        raise EvidenceArchiveError(f"evidence storage unavailable (HTTP {error.code})") from error
    except (OSError, urllib.error.URLError) as error:
        raise EvidenceArchiveError(f"evidence storage unavailable: {error}") from error
    try:
        with response, destination.open("xb") as output:
            if getattr(response, "status", 200) != 200:
                raise EvidenceArchiveError(f"evidence storage returned HTTP {response.status}")
            final_url = response.geturl()
            if not final_url.startswith("https://"):
                raise EvidenceArchiveError("evidence download did not use HTTPS")
            digest = hashlib.sha256()
            count = 0
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                count += len(chunk)
                if count > expected_size:
                    raise EvidenceArchiveError("download exceeds the pinned archive size")
                digest.update(chunk)
                output.write(chunk)
    except (OSError, urllib.error.URLError) as error:
        raise EvidenceArchiveError(f"evidence download failed: {error}") from error
    if count != expected_size:
        raise EvidenceArchiveError(f"truncated archive: expected {expected_size} bytes, received {count}")
    if digest.hexdigest() != expected_sha256:
        raise EvidenceArchiveError("archive SHA-256 does not match the checked-in manifest")


def _archive_members(archive: Path) -> tuple[tarfile.TarFile, dict[str, tarfile.TarInfo]]:
    tar = None
    try:
        tar = tarfile.open(archive, mode="r:gz")
        members = {}
        for member in tar.getmembers():
            path = _safe_member_path(member.name)
            name = path.as_posix()
            if name in members:
                raise EvidenceArchiveError(f"duplicate archive path: {name}")
            if not member.isfile() and not member.isdir():
                raise EvidenceArchiveError(f"unsupported archive entry: {name}")
            members[name] = member
        return tar, members
    except (tarfile.TarError, OSError) as error:
        if tar is not None:
            tar.close()
        raise EvidenceArchiveError(f"invalid or corrupted tar.gz archive: {error}") from error
    except EvidenceArchiveError:
        if tar is not None:
            tar.close()
        raise


def _verify_provenance(root: Path, record: dict) -> None:
    repository_root = Path(__file__).resolve().parents[1]
    original_paths = record.get("original_paths", [])
    for pattern in record.get("provenance_sources", []):
        matches = [path for path in root.rglob("*") if path.is_file()
                   and fnmatch.fnmatchcase(path.relative_to(root).as_posix(), pattern)]
        if not matches:
            prefix = pattern.split("*", 1)[0].split("?", 1)[0].split("[", 1)[0].rstrip("/")
            covered = any(prefix == path or prefix.startswith(path + "/") for path in original_paths)
            if covered or any(char in pattern for char in "*?[") or not (repository_root / pattern).is_file():
                raise EvidenceArchiveError(f"required provenance file is missing: {pattern}")
    for expected in record.get("qualification_records", []):
        path = root / expected["path"]
        try:
            qualification = json.loads(path.read_text(encoding="utf-8"))
            images = qualification["images"]
        except (OSError, KeyError, TypeError, json.JSONDecodeError) as error:
            raise EvidenceArchiveError(f"invalid qualification provenance in {expected['path']}: {error}") from error
        actual = {
            "candidate_source_commit": qualification.get("candidate_source_commit"),
            "control_source_commit": qualification.get("control_source_commit"),
            "candidate_image": images.get("candidate"),
            "control_image": images.get("control"),
            "workload": qualification.get("workload"),
            "host": qualification.get("host"),
        }
        pinned = {key: expected[key] for key in actual}
        if actual != pinned:
            raise EvidenceArchiveError(f"qualification provenance does not match the manifest: {expected['path']}")


def _verify_checksum_manifests(root: Path) -> None:
    for manifest_path in root.rglob("SHA256SUMS*"):
        for line in manifest_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                expected, name = line.split(None, 1)
            except ValueError as error:
                raise EvidenceArchiveError(f"invalid checksum entry in {manifest_path}") from error
            name = name.lstrip("*")
            relative = PurePosixPath(name)
            if relative.is_absolute() or ".." in relative.parts or "\\" in name:
                raise EvidenceArchiveError(f"unsafe checksum path in {manifest_path}: {name}")
            candidates = (manifest_path.parent.joinpath(*relative.parts), root.joinpath(*relative.parts))
            target = next((p for p in candidates if p.is_file()), None)
            if target is None:
                raise EvidenceArchiveError(f"checksum target is missing: {name}")
            try:
                target.resolve().relative_to(root.resolve())
            except ValueError as error:
                raise EvidenceArchiveError(f"checksum target escapes extraction root: {name}") from error
            with target.open("rb") as stream:
                if _sha256(stream) != expected:
                    raise EvidenceArchiveError(f"checksum mismatch: {target.relative_to(root)}")


def _write_members(tar: tarfile.TarFile, members: dict[str, tarfile.TarInfo], destination: Path) -> None:
    destination.mkdir()
    for name, member in members.items():
        target = destination.joinpath(*PurePosixPath(name).parts)
        if member.isdir():
            target.mkdir(parents=True, exist_ok=True)
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        with tar.extractfile(member) as source, target.open("xb") as output:
            shutil.copyfileobj(source, output)
        os.chmod(target, member.mode & 0o777)


def _extract(archive: Path, record: dict, destination: Path) -> None:
    tar, members = _archive_members(archive)
    try:
        expected_files = {entry["path"]: entry for entry in record.get("files", [])}
        evidence_member = members.get("EVIDENCE.json")
        if evidence_member is None or not evidence_member.isfile():
            raise EvidenceArchiveError("archive is missing EVIDENCE.json")
        actual_files = {name for name, member in members.items() if member.isfile() and name != "EVIDENCE.json"}
        if actual_files != set(expected_files):
            raise EvidenceArchiveError("archive file list does not match the checked-in manifest")
        with tar.extractfile(evidence_member) as stream:
            embedded = json.load(stream)
        for key in ("archive_id", "source_revision", "original_paths", "file_count", "uncompressed_bytes", "files"):
            if embedded.get(key) != record.get(key):
                raise EvidenceArchiveError(f"archive provenance does not match the manifest: {key}")
        total = 0
        for name, entry in expected_files.items():
            member = members[name]
            if not member.isfile() or member.size != entry["size_bytes"] or oct(member.mode) != entry["mode"]:
                raise EvidenceArchiveError(f"archive file metadata mismatch: {name}")
            with tar.extractfile(member) as stream:
                if _sha256(stream) != entry["sha256"]:
                    raise EvidenceArchiveError(f"archive file checksum mismatch: {name}")
            total += member.size
        if len(expected_files) != record.get("file_count") or total != record.get("uncompressed_bytes"):
            raise EvidenceArchiveError("archive file count or uncompressed size does not match the manifest")
        if record["archive_id"] == "s1-historical-arm64-1191-v1":
            missing = sorted(set(S1_REQUIRED_FILES) - actual_files)
            if missing:
                raise EvidenceArchiveError(f"S1 archive is missing required files: {', '.join(missing)}")

        _write_members(tar, members, destination)
        _verify_provenance(destination, record)
        _verify_checksum_manifests(destination)
    finally:
        tar.close()


def extract_safe_archive(archive: Path, destination: Path) -> Path:
    destination = destination.resolve()
    if destination.exists():
        raise EvidenceArchiveError(f"destination already exists: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        with tempfile.TemporaryDirectory(prefix=f".{destination.name}.", dir=destination.parent) as temporary:
            temporary = Path(temporary)
            tar, members = _archive_members(archive)
            try:
                extracted = temporary / "extracted"
                _write_members(tar, members, extracted)
            finally:
                tar.close()
            os.replace(extracted, destination)
    except EvidenceArchiveError:
        raise
    except (OSError, tarfile.TarError) as error:
        raise EvidenceArchiveError(f"could not safely extract tar.gz archive: {error}") from error
    return destination


def fetch_and_extract(manifest: dict, archive_id: str, destination: Path) -> Path:
    record = _validate_manifest(manifest, archive_id)
    destination = destination.resolve()
    if destination.exists():
        raise EvidenceArchiveError(f"destination already exists: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        with tempfile.TemporaryDirectory(prefix=f".{destination.name}.", dir=destination.parent) as temporary:
            temporary = Path(temporary)
            archive = temporary / record["asset"]
            _download(record["download_url"], archive, record["archive_size_bytes"], record["archive_sha256"])
            extracted = temporary / "extracted"
            _extract(archive, record, extracted)
            os.replace(extracted, destination)
    except EvidenceArchiveError:
        raise
    except (OSError, tarfile.TarError, json.JSONDecodeError, KeyError, TypeError) as error:
        raise EvidenceArchiveError(f"could not verify evidence archive: {error}") from error
    return destination


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--manifest", type=Path)
    mode.add_argument("--extract-archive", type=Path)
    parser.add_argument("--archive-id")
    parser.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.extract_archive is not None:
            if args.archive_id is not None:
                parser.error("--archive-id is only valid with --manifest")
            path = extract_safe_archive(args.extract_archive, args.destination)
        else:
            if args.archive_id is None:
                parser.error("--archive-id is required with --manifest")
            manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
            path = fetch_and_extract(manifest, args.archive_id, args.destination)
    except (OSError, json.JSONDecodeError, EvidenceArchiveError) as error:
        print(f"evidence retrieval failed: {error}", file=sys.stderr)
        return 1
    print(f"verified evidence archive {args.archive_id} at {path}" if args.manifest
          else f"safely extracted archive at {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

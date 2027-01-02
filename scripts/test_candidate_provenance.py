#!/usr/bin/env python3
"""Unit and negative-control tests for candidate provenance verification."""

from __future__ import annotations

import json
import hashlib
import os
import struct
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

from scripts import candidate_provenance


def build_minimal_elf64_so(
    *,
    e_machine: int = 62,
    glibc_versions: tuple[str, ...] = ("GLIBC_2.34",),
    dynsym_names: tuple[str, ...] = ("pg_trickle_init",),
) -> bytes:
    """Construct a valid minimal ELF64 ET_DYN shared library for test verification."""
    # Section layout after 64-byte ELF header:
    # 0: NULL
    # 1: .dynstr (SHT_STRTAB)
    # 2: .gnu.version_r (SHT_GNU_VERNEED)
    # 3: .dynsym (SHT_DYNSYM)
    strings: list[bytes] = [b"\x00"]
    offsets: dict[str, int] = {}
    cursor = 1
    for name in ("libc.so.6", *glibc_versions, *dynsym_names):
        offsets[name] = cursor
        encoded = name.encode("utf-8") + b"\x00"
        strings.append(encoded)
        cursor += len(encoded)
    dynstr = b"".join(strings)

    # .gnu.version_r: one Elf64_Verneed header + N Elf64_Vernaux entries
    verneed_entries = bytearray()
    aux_offset = 16 if glibc_versions else 0
    verneed_entries += struct.pack(
        "<HHIII",
        1,
        len(glibc_versions),
        offsets["libc.so.6"],
        aux_offset,
        0,
    )
    for idx, ver in enumerate(glibc_versions):
        vna_next = 16 if idx + 1 < len(glibc_versions) else 0
        verneed_entries += struct.pack("<IHHII", 0, 0, idx + 2, offsets[ver], vna_next)

    # .dynsym: NULL symbol + 1 Elf64_Sym (24 bytes) per dynsym_name
    dynsym = bytearray(24)
    for name in dynsym_names:
        dynsym += struct.pack("<IBBHQQ", offsets[name], 0x12, 0, 1, 0, 0)

    body = bytearray(64)
    dynstr_off = len(body)
    body += dynstr
    verneed_off = len(body)
    body += verneed_entries
    dynsym_off = len(body)
    body += dynsym

    shoff = len(body)
    # 4 section headers (64 bytes each)
    body += struct.pack("<IIQQQQIIQQ", 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
    body += struct.pack("<IIQQQQIIQQ", 0, 3, 0, 0, dynstr_off, len(dynstr), 0, 0, 1, 0)
    body += struct.pack("<IIQQQQIIQQ", 0, 0x6FFFFFFE, 0, 0, verneed_off, len(verneed_entries), 1, 1, 4, 0)
    body += struct.pack("<IIQQQQIIQQ", 0, 11, 0, 0, dynsym_off, len(dynsym), 1, 1, 8, 24)

    header = struct.pack(
        "<16sHHIQQQIHHHHHH",
        b"\x7fELF\x02\x01\x01" + b"\x00" * 9,
        3,  # ET_DYN
        e_machine,
        1,
        0,
        0,
        shoff,
        0,
        64,
        0,
        0,
        64,
        4,
        0,
    )
    body[:64] = header
    return bytes(body)


def write_sample_package(
    root: Path,
    *,
    e_machine: int = 62,
    glibc_versions: tuple[str, ...] = ("GLIBC_2.34",),
    dynsym_names: tuple[str, ...] = ("pg_trickle_init",),
    version: str = "0.20.0",
) -> Path:
    lib_dir = root / "usr/lib/postgresql/18/lib"
    ext_dir = root / "usr/share/postgresql/18/extension"
    lib_dir.mkdir(parents=True, exist_ok=True)
    ext_dir.mkdir(parents=True, exist_ok=True)
    (lib_dir / "pg_trickle.so").write_bytes(
        build_minimal_elf64_so(
            e_machine=e_machine,
            glibc_versions=glibc_versions,
            dynsym_names=dynsym_names,
        )
    )
    (ext_dir / "pg_trickle.control").write_text(
        f"default_version = '{version}'\n",
        encoding="utf-8",
    )
    (ext_dir / f"pg_trickle--{version}.sql").write_text("-- sql\n", encoding="utf-8")
    return root


class CandidateProvenanceTests(unittest.TestCase):
    COMMIT = "a" * 40
    OTHER_COMMIT = "b" * 40

    def test_published_release_payload_is_bound_to_archive_and_candidate_identity(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            package = write_sample_package(root / "package", version="0.111.0")
            (package / "release-candidate.json").write_text(json.dumps({
                "candidate_commit": self.COMMIT,
                "build_kind": "exact-release",
                "feature_scope": "default-release",
                "build_provenance": {"cargo_profile": "release", "instrumentation": "none"},
            }), encoding="utf-8")
            archive_path = root / "published.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                archive.add(package / "release-candidate.json", "release/release-candidate.json")
                archive.add(package / "usr/lib/postgresql/18/lib/pg_trickle.so", "release/lib/pg_trickle.so")
                archive.add(
                    package / "usr/share/postgresql/18/extension/pg_trickle.control",
                    "release/extension/pg_trickle.control",
                )
                archive.add(
                    package / "usr/share/postgresql/18/extension/pg_trickle--0.111.0.sql",
                    "release/extension/pg_trickle--0.111.0.sql",
                )
            digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
            verified = candidate_provenance.verify_published_release_payload(
                package_dir=package,
                archive_path=archive_path,
                expected_commit=self.COMMIT,
                expected_archive_sha256=digest,
            )
            self.assertEqual(verified["provenance_kind"], "published-release-archive")
            self.assertEqual(verified["candidate_commit"], self.COMMIT)
            with self.assertRaisesRegex(ValueError, "archive SHA-256 mismatch"):
                candidate_provenance.verify_published_release_payload(
                    package_dir=package,
                    archive_path=archive_path,
                    expected_commit=self.COMMIT,
                    expected_archive_sha256="0" * 64,
                )

    def test_clean_source_check_rejects_changed_and_untracked_vendor_files(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repo = root / "repo"
            repo.mkdir()
            vendor = repo / "vendor/pgrx-pg-sys"
            vendor.mkdir(parents=True)
            source = vendor / "Cargo.toml"
            source.write_text("original\n")
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
            env = dict(os.environ, GIT_AUTHOR_NAME="test", GIT_AUTHOR_EMAIL="test@example.invalid",
                       GIT_COMMITTER_NAME="test", GIT_COMMITTER_EMAIL="test@example.invalid")
            subprocess.run(["git", "-C", str(repo), "commit", "-qm", "fixture"], check=True, env=env)
            commit = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
            package = write_sample_package(root / "package")
            arguments = dict(package_dir=package, candidate_commit=commit, features=["pg18"],
                             cargo_profile="release", pg_version_text="PostgreSQL 18.6",
                             build_host="test", instrumentation="none", require_clean_repo=repo)
            candidate_provenance.emit_provenance(**arguments)
            source.write_text("changed\n")
            with self.assertRaisesRegex(ValueError, "dirty source inputs"):
                candidate_provenance.emit_provenance(**arguments)
            source.write_text("original\n")
            (vendor / "new.rs").write_text("untracked\n")
            with self.assertRaisesRegex(ValueError, "dirty source inputs"):
                candidate_provenance.emit_provenance(**arguments)

    def test_emit_and_verify_valid_package(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp), glibc_versions=("GLIBC_2.17", "GLIBC_2.34"))
            provenance = candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6 (Debian 18.6-1.pgdg12+1)",
                build_host="pg_trickle_builder:pg18",
                instrumentation="none",
                run_id="47631222219",
                run_attempt="1",
            )
            self.assertEqual(provenance["elf"]["max_glibc"], "2.34")
            self.assertEqual(provenance["run_id"], "47631222219")
            self.assertEqual(provenance["run_attempt"], "1")
            verified = candidate_provenance.verify_provenance(
                package_dir=pkg,
                expected_commit=self.COMMIT,
                expected_run_id="47631222219",
                expected_run_attempt="1",
                expected_platform="linux/amd64",
                expected_pg_major=18,
                expected_pg_minor=6,
                max_glibc="2.36",
                required_features=["pg18"],
                forbidden_features=["e2e-unsafe-test-hooks"],
                expected_extension_version="0.20.0",
            )
            self.assertEqual(verified["payload_digest"], provenance["payload_digest"])

    def test_negative_control_rejects_stale_run_id_or_attempt(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
                run_id="1001",
                run_attempt="1",
            )
            with self.assertRaisesRegex(ValueError, "stale candidate provenance run_id"):
                candidate_provenance.verify_provenance(
                    package_dir=pkg,
                    expected_commit=self.COMMIT,
                    expected_run_id="1002",
                    expected_run_attempt="1",
                )
            with self.assertRaisesRegex(ValueError, "stale candidate provenance run_attempt"):
                candidate_provenance.verify_provenance(
                    package_dir=pkg,
                    expected_commit=self.COMMIT,
                    expected_run_id="1001",
                    expected_run_attempt="2",
                )

        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
            )
            with self.assertRaisesRegex(ValueError, "stale candidate provenance run_id"):
                candidate_provenance.verify_provenance(
                    package_dir=pkg,
                    expected_commit=self.COMMIT,
                    expected_run_id="1001",
                )

    def test_verify_pgvector_image_output_accepts_valid_and_rejects_mismatches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            provenance = candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
                run_id="555",
                run_attempt="1",
            )
            files = provenance["files"]
            stat_lines = "\n".join(f"{entry['bytes']}\tregular file\t/{entry['path']}" for entry in files)
            sha_lines = "\n".join(f"{entry['sha256']}  /{entry['path']}" for entry in files)

            def render_output(
                *,
                pg_ver: str = "PostgreSQL 18.7 (Debian 18.7-1.pgdg12+1)",
                vec_ver: str = "0.8.7",
                vec_so: str = "123456\tregular file\t/usr/lib/postgresql/18/lib/vector.so",
                stat_blk: str = stat_lines,
                sha_blk: str = sha_lines,
            ) -> str:
                return "\n".join([
                    candidate_provenance._IMAGE_PG_MARKER,
                    pg_ver,
                    candidate_provenance._IMAGE_VECTOR_CONTROL_MARKER,
                    f"default_version = '{vec_ver}'",
                    candidate_provenance._IMAGE_VECTOR_SO_MARKER,
                    vec_so,
                    candidate_provenance._IMAGE_STAT_MARKER,
                    stat_blk,
                    candidate_provenance._IMAGE_SHA_MARKER,
                    sha_blk,
                ])

            for vec_ver in ("0.8.7", "1.0.0"):
                ok = candidate_provenance.verify_pgvector_image_output(
                    output=render_output(vec_ver=vec_ver),
                    provenance=provenance,
                    expected_pgvector_version=vec_ver,
                    expected_pg_major=18,
                )
                self.assertEqual(ok["pgvector_version"], vec_ver)
                self.assertEqual(ok["verified_files"], len(files))

            with self.assertRaisesRegex(ValueError, "installed pgvector version mismatch"):
                candidate_provenance.verify_pgvector_image_output(
                    output=render_output(vec_ver="0.8.1"),
                    provenance=provenance,
                    expected_pgvector_version="0.8.7",
                )
            with self.assertRaisesRegex(ValueError, "installed pgvector version mismatch"):
                candidate_provenance.verify_pgvector_image_output(
                    output=render_output(vec_ver="0.8.7"),
                    provenance=provenance,
                    expected_pgvector_version="1.0.0",
                )
            with self.assertRaisesRegex(ValueError, "installed PostgreSQL major mismatch"):
                candidate_provenance.verify_pgvector_image_output(
                    output=render_output(pg_ver="PostgreSQL 17.4"),
                    provenance=provenance,
                    expected_pgvector_version="0.8.7",
                )
            with self.assertRaisesRegex(ValueError, "invalid installed vector.so"):
                candidate_provenance.verify_pgvector_image_output(
                    output=render_output(vec_so="123\tsymbolic link\t/usr/lib/postgresql/18/lib/vector.so"),
                    provenance=provenance,
                    expected_pgvector_version="0.8.7",
                )
            tampered_sha = sha_lines.replace(files[0]["sha256"], "0" * 64, 1)
            with self.assertRaisesRegex(ValueError, "installed file SHA-256 mismatch"):
                candidate_provenance.verify_pgvector_image_output(
                    output=render_output(sha_blk=tampered_sha),
                    provenance=provenance,
                    expected_pgvector_version="0.8.7",
                )
            symlink_stat = stat_lines.replace("regular file", "symbolic link", 1)
            with self.assertRaisesRegex(ValueError, "not a regular file"):
                candidate_provenance.verify_pgvector_image_output(
                    output=render_output(stat_blk=symlink_stat),
                    provenance=provenance,
                    expected_pgvector_version="0.8.7",
                )
            with self.assertRaisesRegex(ValueError, "incomplete pgvector image inspection"):
                candidate_provenance.verify_pgvector_image_output(
                    output="partial",
                    provenance=provenance,
                    expected_pgvector_version="0.8.7",
                )
            truncated_sha = "\n".join(sha_lines.splitlines()[:-1])
            with self.assertRaisesRegex(ValueError, "installed pg_trickle files"):
                candidate_provenance.verify_pgvector_image_output(
                    output=render_output(sha_blk=truncated_sha),
                    provenance=provenance,
                    expected_pgvector_version="0.8.7",
                )

    def test_verify_timescaledb_image_output_accepts_valid_and_rejects_mismatches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            provenance = candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.7",
                build_host="builder",
                instrumentation="none",
                run_id="556",
                run_attempt="1",
            )
            files = provenance["files"]
            stat_lines = "\n".join(f"{entry['bytes']}\tregular file\t/{entry['path']}" for entry in files)
            sha_lines = "\n".join(f"{entry['sha256']}  /{entry['path']}" for entry in files)

            def render_output(
                *,
                pg_ver: str = "PostgreSQL 18.7 (Debian 18.7-1.pgdg12+2)",
                ts_ver: str = "2.32.3",
                ts_so: str = "123456\tregular file\t/usr/lib/postgresql/18/lib/timescaledb-2.32.3.so",
                stat_blk: str = stat_lines,
                sha_blk: str = sha_lines,
            ) -> str:
                return "\n".join([
                    candidate_provenance._IMAGE_PG_MARKER,
                    pg_ver,
                    candidate_provenance._IMAGE_EXT_CONTROL_MARKER,
                    f"default_version = '{ts_ver}'",
                    candidate_provenance._IMAGE_EXT_SO_MARKER,
                    ts_so,
                    candidate_provenance._IMAGE_STAT_MARKER,
                    stat_blk,
                    candidate_provenance._IMAGE_SHA_MARKER,
                    sha_blk,
                ])

            ok = candidate_provenance.verify_timescaledb_image_output(
                output=render_output(),
                provenance=provenance,
                expected_timescaledb_version="2.32.3",
                expected_pg_major=18,
            )
            self.assertEqual(ok["timescaledb_version"], "2.32.3")
            self.assertEqual(ok["verified_files"], len(files))

            with self.assertRaisesRegex(ValueError, "installed timescaledb version mismatch"):
                candidate_provenance.verify_timescaledb_image_output(
                    output=render_output(ts_ver="2.31.2"),
                    provenance=provenance,
                    expected_timescaledb_version="2.32.3",
                )
            with self.assertRaisesRegex(ValueError, "invalid installed timescaledb-2.32.3.so"):
                candidate_provenance.verify_timescaledb_image_output(
                    output=render_output(ts_so="123\tsymbolic link\t/usr/lib/postgresql/18/lib/timescaledb-2.32.3.so"),
                    provenance=provenance,
                    expected_timescaledb_version="2.32.3",
                )

    def test_build_e2e_image_from_package_rejects_missing_or_stale_provenance(self) -> None:
        import subprocess

        repo_root = Path(__file__).resolve().parent.parent
        build_script = repo_root / "tests/build_e2e_image.sh"
        with tempfile.TemporaryDirectory() as tmp:
            missing_dir = Path(tmp) / "does-not-exist"
            res_no_dir = subprocess.run(
                [
                    "bash",
                    str(build_script),
                    "--from-package",
                    str(missing_dir),
                    "--expected-commit",
                    self.COMMIT,
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(res_no_dir.returncode, 0)
            self.assertIn("candidate package directory not found", res_no_dir.stderr)

            pkg = write_sample_package(Path(tmp))
            res_missing = subprocess.run(
                [
                    "bash",
                    str(build_script),
                    "--from-package",
                    str(pkg),
                    "--expected-commit",
                    self.COMMIT,
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(res_missing.returncode, 0)
            self.assertIn("missing candidate provenance", res_missing.stderr)

            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
                run_id="9001",
                run_attempt="1",
            )
            res_wrong_run = subprocess.run(
                [
                    "bash",
                    str(build_script),
                    "--from-package",
                    str(pkg),
                    "--expected-commit",
                    self.COMMIT,
                    "--expected-run-id",
                    "9002",
                    "--expected-run-attempt",
                    "1",
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(res_wrong_run.returncode, 0)
            self.assertIn("stale candidate provenance run_id", res_wrong_run.stderr)

    def test_run_light_e2e_rejects_substituted_package_run_id_or_missing_manifest(self) -> None:
        light_script = Path(__file__).resolve().parent / "run_light_e2e_tests.sh"
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            base_env = {
                **os.environ,
                "DOCKER_PLATFORM": "linux/amd64",
                "PGT_EXTENSION_DIR": str(pkg),
                "PGT_REQUIRE_PROVENANCE": "1",
                "PGT_RELEASE_CANDIDATE_COMMIT": self.COMMIT,
            }
            missing = subprocess.run(
                ["bash", str(light_script), "--list"],
                env=base_env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(missing.returncode, 0)
            self.assertIn("missing candidate provenance", missing.stderr)

            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
                run_id="9001",
                run_attempt="1",
            )
            wrong_run = subprocess.run(
                ["bash", str(light_script), "--list"],
                env={
                    **base_env,
                    "PGT_EXPECTED_RUN_ID": "9002",
                    "PGT_EXPECTED_RUN_ATTEMPT": "1",
                },
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(wrong_run.returncode, 0)
            self.assertIn("stale candidate provenance run_id", wrong_run.stderr)

            valid = subprocess.run(
                ["bash", str(light_script), "--list"],
                env={
                    **base_env,
                    "PGT_EXPECTED_RUN_ID": "9001",
                    "PGT_EXPECTED_RUN_ATTEMPT": "1",
                },
                capture_output=True,
                text=True,
            )
            self.assertEqual(valid.returncode, 0, valid.stderr)

    def test_negative_control_rejects_stale_commit_and_missing_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            with self.assertRaisesRegex(ValueError, "missing candidate provenance"):
                candidate_provenance.verify_provenance(package_dir=pkg, expected_commit=self.COMMIT)
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
            )
            with self.assertRaisesRegex(ValueError, "stale candidate provenance"):
                candidate_provenance.verify_provenance(package_dir=pkg, expected_commit=self.OTHER_COMMIT)

    def test_negative_control_rejects_tampered_payload_or_symlink(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
            )
            sql_file = pkg / "usr/share/postgresql/18/extension/pg_trickle--0.20.0.sql"
            sql_file.write_text("-- tampered sql\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "payload files or digest differ"):
                candidate_provenance.verify_provenance(package_dir=pkg, expected_commit=self.COMMIT)

        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="builder",
                instrumentation="none",
            )
            link = pkg / "usr/share/postgresql/18/extension/extra.sql"
            link.symlink_to("pg_trickle--0.20.0.sql")
            with self.assertRaisesRegex(ValueError, "symlinks"):
                candidate_provenance.verify_provenance(package_dir=pkg, expected_commit=self.COMMIT)

    def test_negative_control_rejects_glibc_arch_pg_hooks_and_asan_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp), glibc_versions=("GLIBC_2.38",))
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="ubuntu-24.04",
                instrumentation="none",
            )
            with self.assertRaisesRegex(ValueError, "GLIBC_2.38.*GLIBC_2.36"):
                candidate_provenance.verify_provenance(package_dir=pkg, max_glibc="2.36")
            with self.assertRaisesRegex(ValueError, "architecture/platform mismatch"):
                candidate_provenance.verify_provenance(package_dir=pkg, expected_platform="linux/arm64")
            with self.assertRaisesRegex(ValueError, "PostgreSQL minor mismatch"):
                candidate_provenance.verify_provenance(package_dir=pkg, expected_pg_major=18, expected_pg_minor=7)

        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp), dynsym_names=("__asan_init", "pg_trickle_init"))
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["pg18", "e2e-unsafe-test-hooks"],
                cargo_profile="release",
                pg_version_text="PostgreSQL 18.6",
                build_host="asan-builder",
                instrumentation="asan",
            )
            manifest = json.loads((pkg / "candidate-provenance.json").read_text(encoding="utf-8"))
            # Even if manifest JSON is forged to claim instrumentation=none, ELF check catches __asan_init.
            manifest["instrumentation"] = "none"
            (pkg / "candidate-provenance.json").write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "forbidden feature flag 'e2e-unsafe-test-hooks'"):
                candidate_provenance.verify_provenance(
                    package_dir=pkg,
                    forbidden_features=["e2e-unsafe-test-hooks"],
                )
            with self.assertRaisesRegex(ValueError, "compiled ELF instrumentation mismatch"):
                candidate_provenance.verify_provenance(
                    package_dir=pkg,
                    forbidden_features=[],
                    expected_instrumentation="none",
                )

        with tempfile.TemporaryDirectory() as tmp:
            pkg = write_sample_package(Path(tmp))
            candidate_provenance.emit_provenance(
                package_dir=pkg,
                candidate_commit=self.COMMIT,
                features=["default"],
                cargo_profile="debug",
                pg_version_text="PostgreSQL 18.6",
                build_host="debug-builder",
                instrumentation="none",
            )
            with self.assertRaisesRegex(ValueError, "cargo_profile mismatch"):
                candidate_provenance.verify_provenance(
                    package_dir=pkg,
                    expected_profile="release",
                )
            with self.assertRaisesRegex(ValueError, "missing required feature flag 'pg18'"):
                candidate_provenance.verify_provenance(
                    package_dir=pkg,
                    expected_profile="debug",
                    required_features=["pg18"],
                )


if __name__ == "__main__":
    unittest.main()

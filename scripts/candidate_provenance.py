#!/usr/bin/env python3
"""Emit and verify immutable candidate provenance for build-once/test-many packages."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import struct
import subprocess
import sys
import tarfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.release_install_attestation import PAYLOAD_ROOTS, payload_digest, payload_files
except ImportError:  # pragma: no cover - direct CLI invocation
    from release_install_attestation import PAYLOAD_ROOTS, payload_digest, payload_files


SCHEMA_VERSION = 1
_ELF_MAGIC = b"\x7fELF"
_ELFCLASS64 = 2
_ELFDATA2LSB = 1
_ET_DYN = 3
_EM_NAMES = {
    62: "amd64",
    183: "arm64",
}
_SHT_STRTAB = 3
_SHT_DYNSYM = 11
_SHT_GNU_VERNEED = 0x6FFFFFFE
_GLIBC_VERSION_RE = re.compile(r"^GLIBC_(\d+)\.(\d+)(?:\.(\d+))?$")
_CONTROL_VERSION_RE = re.compile(r"^\s*default_version\s*=\s*'([^']+)'", re.M)
_ASAN_SYMBOL_PREFIXES = ("__asan_", "__tsan_", "__msan_", "__ubsan_")


def parse_version_tuple(version: str) -> tuple[int, ...]:
    parts = [int(part) for part in version.split(".")]
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts)


def parse_elf64_metadata(so_path: Path) -> dict[str, object]:
    """Inspect an ELF64 shared library without external binutils dependencies."""
    data = so_path.read_bytes()
    if len(data) < 64 or data[:4] != _ELF_MAGIC:
        raise ValueError(f"{so_path} is not a valid ELF binary")
    ei_class, ei_data = data[4], data[5]
    if ei_class != _ELFCLASS64 or ei_data != _ELFDATA2LSB:
        raise ValueError(f"{so_path} has unsupported ELF class/endianness ({ei_class}, {ei_data})")

    e_type, e_machine = struct.unpack_from("<HH", data, 16)
    if e_type != _ET_DYN:
        raise ValueError(f"{so_path} is not an ELF shared object (e_type={e_type})")
    arch = _EM_NAMES.get(e_machine)
    if arch is None:
        raise ValueError(f"{so_path} has unsupported ELF e_machine={e_machine}")

    e_shoff = struct.unpack_from("<Q", data, 40)[0]
    e_shentsize, e_shnum, e_shstrndx = struct.unpack_from("<HHH", data, 58)
    if e_shoff == 0 or e_shnum == 0 or e_shentsize < 64:
        raise ValueError(f"{so_path} is missing ELF section headers")

    sections: list[tuple[int, int, int, int, int, int]] = []
    for index in range(e_shnum):
        offset = e_shoff + index * e_shentsize
        if offset + 64 > len(data):
            raise ValueError(f"{so_path} has truncated ELF section header {index}")
        sh_name, sh_type = struct.unpack_from("<II", data, offset)
        sh_offset, sh_size, sh_link, sh_info = struct.unpack_from("<QQII", data, offset + 24)
        if sh_offset + sh_size > len(data):
            raise ValueError(f"{so_path} has out-of-bounds ELF section {index}")
        sections.append((sh_name, sh_type, sh_offset, sh_size, sh_link, sh_info))

    def read_cstr(strtab: bytes, pos: int) -> str:
        if pos < 0 or pos >= len(strtab):
            return ""
        end = strtab.find(b"\x00", pos)
        if end == -1:
            end = len(strtab)
        return strtab[pos:end].decode("utf-8", errors="replace")

    max_glibc: str | None = None
    max_glibc_tuple: tuple[int, ...] = ()
    sanitizer_symbols: list[str] = []

    for _sh_name, sh_type, sh_offset, sh_size, sh_link, _sh_info in sections:
        if sh_type == _SHT_GNU_VERNEED:
            if sh_link >= len(sections) or sections[sh_link][1] != _SHT_STRTAB:
                raise ValueError(f"{so_path} .gnu.version_r references invalid string table {sh_link}")
            _, _, str_off, str_size, _, _ = sections[sh_link]
            strtab = data[str_off : str_off + str_size]
            pos = sh_offset
            limit = sh_offset + sh_size
            while pos + 16 <= limit:
                vn_version, vn_cnt, _vn_file, vn_aux, vn_next = struct.unpack_from("<HHIII", data, pos)
                if vn_version != 1:
                    break
                aux_pos = pos + vn_aux
                for _ in range(vn_cnt):
                    if aux_pos + 16 > limit:
                        break
                    _vna_hash, _vna_flags, _vna_other, vna_name, vna_next = struct.unpack_from("<IHHII", data, aux_pos)
                    symbol_ver = read_cstr(strtab, vna_name)
                    match = _GLIBC_VERSION_RE.match(symbol_ver)
                    if match:
                        ver_text = symbol_ver.removeprefix("GLIBC_")
                        ver_tuple = parse_version_tuple(ver_text)
                        if ver_tuple > max_glibc_tuple:
                            max_glibc_tuple = ver_tuple
                            max_glibc = ver_text
                    if vna_next == 0:
                        break
                    aux_pos += vna_next
                if vn_next == 0:
                    break
                pos += vn_next
        elif sh_type == _SHT_DYNSYM:
            if sh_link >= len(sections) or sections[sh_link][1] != _SHT_STRTAB:
                continue
            _, _, str_off, str_size, _, _ = sections[sh_link]
            strtab = data[str_off : str_off + str_size]
            for sym_off in range(sh_offset, sh_offset + sh_size - 23, 24):
                st_name = struct.unpack_from("<I", data, sym_off)[0]
                name = read_cstr(strtab, st_name)
                if name.startswith(_ASAN_SYMBOL_PREFIXES) and len(sanitizer_symbols) < 8:
                    sanitizer_symbols.append(name)

    instrumentation = "none"
    for sym in sanitizer_symbols:
        if sym.startswith("__asan_"):
            instrumentation = "asan"
            break
        if sym.startswith("__tsan_"):
            instrumentation = "tsan"
            break
        if sym.startswith("__msan_"):
            instrumentation = "msan"
            break
        if sym.startswith("__ubsan_"):
            instrumentation = "ubsan"
            break

    return {
        "platform": f"linux/{arch}",
        "arch": arch,
        "elf_machine": e_machine,
        "max_glibc": max_glibc,
        "instrumentation": instrumentation,
        "sanitizer_symbols": sanitizer_symbols,
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def _assert_no_payload_symlinks(package_dir: Path) -> None:
    for relative_root in PAYLOAD_ROOTS:
        root = package_dir / relative_root
        if not root.is_dir():
            raise ValueError(f"package is missing {relative_root}")
        for path in sorted(root.rglob("*")):
            if path.is_symlink():
                raise ValueError(f"package payload must not contain symlinks: {path.relative_to(package_dir)}")


def _parse_control_version(package_dir: Path) -> str:
    control_path = package_dir / "usr/share/postgresql/18/extension/pg_trickle.control"
    if not control_path.is_file():
        raise ValueError("package is missing pg_trickle.control")
    match = _CONTROL_VERSION_RE.search(control_path.read_text(encoding="utf-8"))
    if not match:
        raise ValueError("pg_trickle.control is missing default_version")
    version = match.group(1)
    sql_path = package_dir / f"usr/share/postgresql/18/extension/pg_trickle--{version}.sql"
    if not sql_path.is_file():
        raise ValueError(f"package is missing install SQL script for version {version}: {sql_path.name}")
    return version


def _parse_pg_version(version_output: str) -> dict[str, object]:
    # Examples: "PostgreSQL 18.6 (Debian 18.6-1.pgdg12+1)", "PostgreSQL 18.7"
    match = re.search(r"PostgreSQL\s+(\d+)\.(\d+)", version_output)
    if not match:
        raise ValueError(f"could not parse pg_config --version output: {version_output!r}")
    major = int(match.group(1))
    minor = int(match.group(2))
    return {
        "version_text": version_output.strip(),
        "major": major,
        "minor": minor,
        "version_num": major * 10000 + minor,
    }


def _git_output(repo_root: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", *args],
        cwd=repo_root,
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if completed.returncode != 0:
        raise RuntimeError(completed.stderr.strip() or f"git {' '.join(args)} failed")
    return completed.stdout.strip()


def normalize_platform(platform: str) -> str:
    text = platform.strip().lower().replace("-", "/")
    if text in ("linux/x86_64", "x86_64"):
        return "linux/amd64"
    if text in ("linux/aarch64", "aarch64"):
        return "linux/arm64"
    if text in ("amd64", "arm64"):
        return f"linux/{text}"
    return text


def emit_provenance(
    *,
    package_dir: Path,
    candidate_commit: str,
    features: list[str],
    cargo_profile: str,
    pg_version_text: str,
    build_host: str,
    instrumentation: str,
    run_id: str | None = None,
    run_attempt: str | None = None,
    output_path: Path | None = None,
    require_clean_repo: Path | None = None,
) -> dict[str, object]:
    if not re.fullmatch(r"[0-9a-f]{40}", candidate_commit):
        raise ValueError(f"candidate commit must be a lowercase 40-char SHA, got {candidate_commit!r}")
    if require_clean_repo is not None:
        head_commit = _git_output(require_clean_repo, "rev-parse", "HEAD")
        if head_commit != candidate_commit:
            raise ValueError(f"HEAD ({head_commit}) does not match candidate_commit ({candidate_commit})")
        dirty = _git_output(
            require_clean_repo,
            "status",
            "--porcelain",
            "--untracked-files=all",
            "--",
            "src",
            "verification",
            "vendor/pgrx-pg-sys",
            "sql",
            ".cargo/config.toml",
            "build.rs",
            "scripts/gen_test_schema.py",
            "scripts/stage_package_sql.py",
            "scripts/check_sql_api_policy.py",
            "scripts/check_upgrade_boundary.py",
            "scripts/sql_api_policy.json",
            "Cargo.toml",
            "Cargo.lock",
            "pg_trickle.control",
        )
        if dirty:
            raise ValueError(f"refusing to emit provenance from dirty source inputs:\n{dirty}")

    resolved_pkg = package_dir.resolve()
    _assert_no_payload_symlinks(resolved_pkg)
    files = payload_files(resolved_pkg)
    digest = payload_digest(files)
    so_path = resolved_pkg / "usr/lib/postgresql/18/lib/pg_trickle.so"
    if not so_path.is_file():
        raise ValueError(f"missing compiled shared library: {so_path}")
    elf = parse_elf64_metadata(so_path)
    if elf["instrumentation"] != instrumentation:
        raise ValueError(
            f"ELF instrumentation {elf['instrumentation']!r} differs from declared {instrumentation!r}"
        )
    extension_version = _parse_control_version(resolved_pkg)
    pg_info = _parse_pg_version(pg_version_text)

    normalized_features = sorted({item.strip() for item in features if item.strip()})
    provenance = {
        "schema_version": SCHEMA_VERSION,
        "candidate_commit": candidate_commit,
        "run_id": run_id.strip() if run_id and run_id.strip() else None,
        "run_attempt": run_attempt.strip() if run_attempt and run_attempt.strip() else None,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "platform": elf["platform"],
        "arch": elf["arch"],
        "build_host": build_host,
        "cargo_profile": cargo_profile,
        "features": normalized_features,
        "instrumentation": elf["instrumentation"],
        "extension_version": extension_version,
        "pg_config": pg_info,
        "elf": elf,
        "payload_digest": digest,
        "files": files,
    }
    target = (output_path or (resolved_pkg / "candidate-provenance.json")).resolve()
    target.write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")
    return provenance


def verify_provenance(
    *,
    package_dir: Path,
    provenance_path: Path | None = None,
    expected_commit: str | None = None,
    expected_run_id: str | None = None,
    expected_run_attempt: str | None = None,
    expected_platform: str | None = None,
    expected_pg_major: int | None = None,
    expected_pg_minor: int | None = None,
    max_glibc: str | None = None,
    expected_profile: str = "release",
    expected_instrumentation: str = "none",
    required_features: list[str] | None = None,
    forbidden_features: list[str] | None = None,
    expected_extension_version: str | None = None,
) -> dict[str, object]:
    resolved_pkg = package_dir.resolve()
    manifest_path = (provenance_path or (resolved_pkg / "candidate-provenance.json")).resolve()
    if not manifest_path.is_file():
        raise ValueError(f"missing candidate provenance manifest: {manifest_path}")

    provenance = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(provenance, dict) or provenance.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("unsupported or invalid candidate provenance manifest schema")

    commit = provenance.get("candidate_commit")
    if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError(f"invalid candidate_commit in provenance: {commit!r}")
    if expected_commit is not None and commit != expected_commit:
        raise ValueError(f"stale candidate provenance: expected commit {expected_commit}, got {commit}")

    if expected_run_id is not None:
        actual_run_id = provenance.get("run_id")
        if actual_run_id != expected_run_id:
            raise ValueError(f"stale candidate provenance run_id: expected {expected_run_id!r}, got {actual_run_id!r}")
    if expected_run_attempt is not None:
        actual_run_attempt = provenance.get("run_attempt")
        if actual_run_attempt != expected_run_attempt:
            raise ValueError(
                f"stale candidate provenance run_attempt: expected {expected_run_attempt!r}, got {actual_run_attempt!r}"
            )

    profile = provenance.get("cargo_profile")
    if profile != expected_profile:
        raise ValueError(f"cargo_profile mismatch: expected {expected_profile!r}, got {profile!r}")

    declared_features = set(provenance.get("features") or [])
    for feature in required_features or []:
        if feature not in declared_features:
            raise ValueError(f"missing required feature flag {feature!r} in provenance ({sorted(declared_features)})")
    for feature in forbidden_features or []:
        if feature in declared_features:
            raise ValueError(f"forbidden feature flag {feature!r} present in provenance")

    declared_inst = provenance.get("instrumentation")
    if declared_inst != expected_instrumentation:
        raise ValueError(
            f"instrumentation mismatch: expected {expected_instrumentation!r}, got {declared_inst!r}"
        )

    _assert_no_payload_symlinks(resolved_pkg)
    actual_files = payload_files(resolved_pkg)
    actual_digest = payload_digest(actual_files)
    if provenance.get("payload_digest") != actual_digest or provenance.get("files") != actual_files:
        raise ValueError("package payload files or digest differ from candidate provenance")

    so_path = resolved_pkg / "usr/lib/postgresql/18/lib/pg_trickle.so"
    if not so_path.is_file():
        raise ValueError(f"missing shared library binary: {so_path}")
    elf = parse_elf64_metadata(so_path)
    if elf["instrumentation"] != expected_instrumentation:
        raise ValueError(
            f"compiled ELF instrumentation mismatch: expected {expected_instrumentation!r}, "
            f"found {elf['instrumentation']!r} ({elf['sanitizer_symbols']})"
        )
    if expected_platform is not None:
        normalized_expected = normalize_platform(expected_platform)
        if elf["platform"] != normalized_expected or provenance.get("platform") != normalized_expected:
            raise ValueError(
                f"architecture/platform mismatch: expected {normalized_expected}, "
                f"provenance={provenance.get('platform')}, elf={elf['platform']}"
            )

    pg_info = provenance.get("pg_config") or {}
    if expected_pg_major is not None and pg_info.get("major") != expected_pg_major:
        raise ValueError(f"PostgreSQL major mismatch: expected {expected_pg_major}, got {pg_info.get('major')!r}")
    if expected_pg_minor is not None and pg_info.get("minor") != expected_pg_minor:
        raise ValueError(f"PostgreSQL minor mismatch: expected {expected_pg_minor}, got {pg_info.get('minor')!r}")

    if max_glibc is not None and elf.get("max_glibc") is not None:
        if parse_version_tuple(str(elf["max_glibc"])) > parse_version_tuple(max_glibc):
            raise ValueError(
                f"ELF requires GLIBC_{elf['max_glibc']}, exceeding runtime ceiling GLIBC_{max_glibc}"
            )

    control_version = _parse_control_version(resolved_pkg)
    if provenance.get("extension_version") != control_version:
        raise ValueError(
            f"extension_version mismatch: manifest={provenance.get('extension_version')!r}, control={control_version!r}"
        )
    if expected_extension_version is not None and control_version != expected_extension_version:
        raise ValueError(
            f"extension version mismatch: expected {expected_extension_version!r}, got {control_version!r}"
        )

    return provenance


def verify_published_release_payload(
    *,
    package_dir: Path,
    archive_path: Path,
    expected_commit: str,
    expected_archive_sha256: str,
) -> dict[str, object]:
    """Bind an installed release-bundle payload to its published archive identity."""
    if hashlib.sha256(archive_path.read_bytes()).hexdigest() != expected_archive_sha256:
        raise ValueError("published release package archive SHA-256 mismatch")
    _assert_no_payload_symlinks(package_dir)
    installed_files = payload_files(package_dir)
    archive_files: list[dict[str, object]] = []
    with tarfile.open(archive_path, "r:gz") as archive:
        roots = {name.split("/", 1)[0] for name in archive.getnames() if "/" in name}
        if len(roots) != 1:
            raise ValueError("published release archive has ambiguous package roots")
        root = roots.pop()
        identity_members = [member for member in archive.getmembers() if member.name == f"{root}/release-candidate.json"]
        if len(identity_members) != 1:
            raise ValueError("published release archive is missing a unique release-candidate.json")
        identity_stream = archive.extractfile(identity_members[0])
        if identity_stream is None:
            raise ValueError("could not read published release candidate identity")
        identity = json.loads(identity_stream.read())
        if not isinstance(identity, dict) or not isinstance(identity.get("build_provenance"), dict):
            raise ValueError("published release package identity is malformed")
        if (
            identity.get("candidate_commit") != expected_commit
            or identity.get("build_kind") != "exact-release"
            or identity.get("feature_scope") != "default-release"
            or identity.get("build_provenance", {}).get("cargo_profile") != "release"
            or identity.get("build_provenance", {}).get("instrumentation") != "none"
        ):
            raise ValueError("published release package identity or build provenance mismatch")
        for member in archive.getmembers():
            if (member.issym() or member.islnk()) and (
                member.name.startswith(f"{root}/lib/") or member.name.startswith(f"{root}/extension/")
            ):
                raise ValueError(f"published release payload contains a link: {member.name}")
            if not member.isfile():
                continue
            if member.name.startswith(f"{root}/lib/"):
                relative = "usr/lib/postgresql/18/lib/" + member.name[len(f"{root}/lib/"):]
            elif member.name.startswith(f"{root}/extension/"):
                relative = "usr/share/postgresql/18/extension/" + member.name[len(f"{root}/extension/"):]
            else:
                continue
            stream = archive.extractfile(member)
            if stream is None:
                raise ValueError(f"could not read release payload member {member.name}")
            data = stream.read()
            archive_files.append({"path": relative, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
    archive_files.sort(key=lambda item: str(item["path"]))
    if archive_files != installed_files:
        raise ValueError("installed package payload differs from the published release archive")
    library = package_dir / "usr/lib/postgresql/18/lib/pg_trickle.so"
    elf = parse_elf64_metadata(library)
    if elf["instrumentation"] != "none":
        raise ValueError("published release package contains instrumented pg_trickle binary")
    version = _parse_control_version(package_dir)
    return {
        "provenance_kind": "published-release-archive",
        "candidate_commit": expected_commit,
        "archive_sha256": expected_archive_sha256,
        "payload_digest": payload_digest(installed_files),
        "files": installed_files,
        "extension_version": version,
        "platform": elf["platform"],
        "arch": elf["arch"],
        "elf": elf,
        "build_kind": identity["build_kind"],
        "feature_scope": identity["feature_scope"],
    }


_IMAGE_PG_MARKER = "---PG_TRICKLE_PG_VERSION---"
_IMAGE_PGT_CONTROL_MARKER = "---PG_TRICKLE_PGT_CONTROL---"
_IMAGE_PGT_SO_MARKER = "---PG_TRICKLE_PGT_SO---"
_IMAGE_VECTOR_CONTROL_MARKER = "---PG_TRICKLE_VECTOR_CONTROL---"
_IMAGE_VECTOR_SO_MARKER = "---PG_TRICKLE_VECTOR_SO---"
_IMAGE_EXT_CONTROL_MARKER = "---PG_TRICKLE_EXT_CONTROL---"
_IMAGE_EXT_SO_MARKER = "---PG_TRICKLE_EXT_SO---"
_IMAGE_STAT_MARKER = "---PG_TRICKLE_STAT---"
_IMAGE_SHA_MARKER = "---PG_TRICKLE_SHA256---"


def _verify_extension_image_output(
    *,
    output: str,
    provenance: dict[str, object],
    extension_label: str,
    control_name: str,
    expected_extension_version: str,
    expected_so_path: str,
    control_marker: str,
    so_marker: str,
    version_result_key: str,
    expected_pg_major: int = 18,
) -> dict[str, object]:
    """Verify assembled extension container image output against verified package provenance."""
    sections: dict[str, str] = {}
    markers = (
        _IMAGE_PG_MARKER,
        control_marker,
        so_marker,
        _IMAGE_STAT_MARKER,
        _IMAGE_SHA_MARKER,
    )
    current_key: str | None = None
    current_lines: list[str] = []
    for line in output.splitlines():
        if line in markers:
            if current_key is not None:
                sections[current_key] = "\n".join(current_lines)
            current_key = line
            current_lines = []
        elif current_key is not None:
            current_lines.append(line)
    if current_key is not None:
        sections[current_key] = "\n".join(current_lines)

    missing_sections = [m for m in markers if m not in sections]
    if missing_sections:
        raise ValueError(f"incomplete {extension_label} image inspection output; missing {missing_sections}")

    pg_info = _parse_pg_version(sections[_IMAGE_PG_MARKER])
    if pg_info["major"] != expected_pg_major:
        raise ValueError(
            f"installed PostgreSQL major mismatch: expected {expected_pg_major}, got {pg_info['major']!r}"
        )

    vc_match = _CONTROL_VERSION_RE.search(sections[control_marker])
    if not vc_match:
        raise ValueError(f"installed {control_name} is missing default_version")
    installed_ext = vc_match.group(1)
    if installed_ext != expected_extension_version:
        raise ValueError(
            f"installed {extension_label} version mismatch: expected {expected_extension_version!r}, got {installed_ext!r}"
        )

    so_parts = sections[so_marker].strip().split("\t", 2)
    if len(so_parts) != 3:
        raise ValueError(f"unexpected {Path(expected_so_path).name} stat output: {sections[so_marker]!r}")
    so_bytes, so_type, so_path = so_parts
    if so_path != expected_so_path or so_type != "regular file" or int(so_bytes) <= 0:
        raise ValueError(f"invalid installed {Path(expected_so_path).name} entry: {sections[so_marker]!r}")

    expected_files = provenance.get("files")
    if not isinstance(expected_files, list) or not expected_files:
        raise ValueError("provenance manifest is missing payload file list")

    stat_lines = [line for line in sections[_IMAGE_STAT_MARKER].splitlines() if line]
    sha_lines = [line for line in sections[_IMAGE_SHA_MARKER].splitlines() if line]
    if len(stat_lines) != len(expected_files) or len(sha_lines) != len(expected_files):
        raise ValueError(
            f"expected {len(expected_files)} installed pg_trickle files, observed {len(stat_lines)} stat and {len(sha_lines)} sha256 entries"
        )

    for expected, stat_line, sha_line in zip(expected_files, stat_lines, sha_lines):
        expected_path = f"/{expected['path']}"
        stat_parts = stat_line.split("\t", 2)
        if len(stat_parts) != 3:
            raise ValueError(f"unexpected stat line format: {stat_line!r}")
        size_text, file_type, stat_path = stat_parts
        if stat_path != expected_path:
            raise ValueError(f"installed file path mismatch: expected {expected_path!r}, got {stat_path!r}")
        if file_type not in ("regular file", "regular empty file"):
            raise ValueError(f"installed path is not a regular file ({file_type}): {expected_path!r}")
        if int(size_text) != int(expected["bytes"]):
            raise ValueError(
                f"installed file size mismatch for {expected_path}: expected {expected['bytes']}, got {size_text}"
            )
        sha_parts = sha_line.split(None, 1)
        if len(sha_parts) != 2:
            raise ValueError(f"unexpected sha256sum line format: {sha_line!r}")
        digest, sha_path = sha_parts
        if sha_path != expected_path:
            raise ValueError(f"sha256sum path mismatch: expected {expected_path!r}, got {sha_path!r}")
        if digest != expected["sha256"]:
            raise ValueError(
                f"installed file SHA-256 mismatch for {expected_path}: expected {expected['sha256']}, got {digest}"
            )

    return {
        "pg_version": pg_info,
        version_result_key: installed_ext,
        "verified_files": len(expected_files),
        "payload_digest": provenance["payload_digest"],
    }


def verify_pgvector_image_output(
    *,
    output: str,
    provenance: dict[str, object],
    expected_pgvector_version: str,
    expected_pg_major: int = 18,
) -> dict[str, object]:
    """Verify assembled pgvector container image output against verified package provenance."""
    return _verify_extension_image_output(
        output=output,
        provenance=provenance,
        extension_label="pgvector",
        control_name="vector.control",
        expected_extension_version=expected_pgvector_version,
        expected_so_path="/usr/lib/postgresql/18/lib/vector.so",
        control_marker=_IMAGE_VECTOR_CONTROL_MARKER,
        so_marker=_IMAGE_VECTOR_SO_MARKER,
        version_result_key="pgvector_version",
        expected_pg_major=expected_pg_major,
    )


def verify_pgtrickle_image_output(
    *,
    output: str,
    provenance: dict[str, object],
    expected_pg_major: int = 18,
) -> dict[str, object]:
    """Verify a stock PostgreSQL E2E image against the exact pg_trickle package."""
    return _verify_extension_image_output(
        output=output,
        provenance=provenance,
        extension_label="pg_trickle",
        control_name="pg_trickle.control",
        expected_extension_version=str(provenance.get("extension_version", "")),
        expected_so_path="/usr/lib/postgresql/18/lib/pg_trickle.so",
        control_marker=_IMAGE_PGT_CONTROL_MARKER,
        so_marker=_IMAGE_PGT_SO_MARKER,
        version_result_key="pg_trickle_version",
        expected_pg_major=expected_pg_major,
    )


def verify_timescaledb_image_output(
    *,
    output: str,
    provenance: dict[str, object],
    expected_timescaledb_version: str,
    expected_pg_major: int = 18,
) -> dict[str, object]:
    """Verify assembled TimescaleDB container image output against verified package provenance."""
    return _verify_extension_image_output(
        output=output,
        provenance=provenance,
        extension_label="timescaledb",
        control_name="timescaledb.control",
        expected_extension_version=expected_timescaledb_version,
        expected_so_path=f"/usr/lib/postgresql/18/lib/timescaledb-{expected_timescaledb_version}.so",
        control_marker=_IMAGE_EXT_CONTROL_MARKER,
        so_marker=_IMAGE_EXT_SO_MARKER,
        version_result_key="timescaledb_version",
        expected_pg_major=expected_pg_major,
    )


def _verify_extension_image(
    *,
    image: str,
    provenance: dict[str, object],
    control_path: str,
    so_path: str,
    control_marker: str,
    so_marker: str,
    cmd_name: str,
    output_verifier,
    platform: str | None = None,
) -> dict[str, object]:
    """Inspect a built extension E2E Docker image against verified candidate provenance."""
    expected_files = provenance.get("files")
    if not isinstance(expected_files, list) or not expected_files:
        raise ValueError("provenance manifest is missing payload file list")
    paths: list[str] = []
    for entry in expected_files:
        rel = str(entry["path"])
        if "\n" in rel or "\0" in rel or "\t" in rel:
            raise ValueError(f"unsupported character in candidate path: {rel!r}")
        paths.append(f"/{rel}")

    script = "\n".join(
        [
            f'printf "%s\\n" "{_IMAGE_PG_MARKER}"',
            "pg_config --version",
            f'printf "%s\\n" "{control_marker}"',
            f"cat {control_path}",
            f'printf "%s\\n" "{so_marker}"',
            f'stat -c "%s\t%F\t%n" {so_path}',
            f'printf "%s\\n" "{_IMAGE_STAT_MARKER}"',
            'stat -c "%s\t%F\t%n" -- "$@"',
            f'printf "%s\\n" "{_IMAGE_SHA_MARKER}"',
            'sha256sum -- "$@"',
        ]
    )
    cmd = ["docker", "run", "--rm"]
    if platform:
        cmd.extend(["--platform", platform])
    cmd.extend(["--entrypoint", "sh", image, "-eu", "-c", script, cmd_name, *paths])
    completed = subprocess.run(cmd, check=False, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if completed.returncode != 0:
        raise RuntimeError(completed.stderr.strip() or f"docker run verification failed with {completed.returncode}")
    return output_verifier(completed.stdout)


def verify_pgvector_image(
    *,
    image: str,
    provenance: dict[str, object],
    expected_pgvector_version: str,
    expected_pg_major: int = 18,
    platform: str | None = None,
) -> dict[str, object]:
    """Inspect a built pgvector E2E Docker image against verified candidate provenance."""
    return _verify_extension_image(
        image=image,
        provenance=provenance,
        control_path="/usr/share/postgresql/18/extension/vector.control",
        so_path="/usr/lib/postgresql/18/lib/vector.so",
        control_marker=_IMAGE_VECTOR_CONTROL_MARKER,
        so_marker=_IMAGE_VECTOR_SO_MARKER,
        cmd_name="verify-pgvector-image",
        platform=platform,
        output_verifier=lambda out: verify_pgvector_image_output(
            output=out,
            provenance=provenance,
            expected_pgvector_version=expected_pgvector_version,
            expected_pg_major=expected_pg_major,
        ),
    )


def verify_pgtrickle_image(
    *,
    image: str,
    provenance: dict[str, object],
    expected_pg_major: int = 18,
    platform: str | None = None,
) -> dict[str, object]:
    """Inspect a stock PostgreSQL E2E image against the exact pg_trickle package."""
    return _verify_extension_image(
        image=image,
        provenance=provenance,
        control_path="/usr/share/postgresql/18/extension/pg_trickle.control",
        so_path="/usr/lib/postgresql/18/lib/pg_trickle.so",
        control_marker=_IMAGE_PGT_CONTROL_MARKER,
        so_marker=_IMAGE_PGT_SO_MARKER,
        cmd_name="verify-e2e-image",
        platform=platform,
        output_verifier=lambda out: verify_pgtrickle_image_output(
            output=out,
            provenance=provenance,
            expected_pg_major=expected_pg_major,
        ),
    )


def verify_timescaledb_image(
    *,
    image: str,
    provenance: dict[str, object],
    expected_timescaledb_version: str,
    expected_pg_major: int = 18,
    platform: str | None = None,
) -> dict[str, object]:
    """Inspect a built TimescaleDB E2E Docker image against verified candidate provenance."""
    return _verify_extension_image(
        image=image,
        provenance=provenance,
        control_path="/usr/share/postgresql/18/extension/timescaledb.control",
        so_path=f"/usr/lib/postgresql/18/lib/timescaledb-{expected_timescaledb_version}.so",
        control_marker=_IMAGE_EXT_CONTROL_MARKER,
        so_marker=_IMAGE_EXT_SO_MARKER,
        cmd_name="verify-timescaledb-image",
        platform=platform,
        output_verifier=lambda out: verify_timescaledb_image_output(
            output=out,
            provenance=provenance,
            expected_timescaledb_version=expected_timescaledb_version,
            expected_pg_major=expected_pg_major,
        ),
    )


def _detect_pg_version_text(pg_config_bin: str | None) -> str:
    cmd = [pg_config_bin or "pg_config", "--version"]
    completed = subprocess.run(cmd, check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return completed.stdout.strip()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    emit_p = sub.add_parser("emit", help="Emit candidate-provenance.json for a packaged extension")
    emit_p.add_argument("--package-dir", type=Path, required=True)
    emit_p.add_argument("--output", type=Path)
    emit_p.add_argument("--candidate-commit", default=os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT"))
    emit_p.add_argument("--repo-root", type=Path, default=Path.cwd())
    emit_p.add_argument("--require-clean", action="store_true")
    emit_p.add_argument("--features", default="pg18")
    emit_p.add_argument("--cargo-profile", default="release")
    emit_p.add_argument("--instrumentation", default="none")
    emit_p.add_argument("--pg-config", default=os.environ.get("PG_CONFIG", "pg_config"))
    emit_p.add_argument("--pg-version-text")
    emit_p.add_argument("--build-host", default=os.environ.get("PGT_BUILD_HOST", "host"))
    emit_p.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID"))
    emit_p.add_argument("--run-attempt", default=os.environ.get("GITHUB_RUN_ATTEMPT"))

    def add_verify_args(subparser, extra_flag: str | None = None) -> None:
        if extra_flag:
            subparser.add_argument(extra_flag, required=True)
        subparser.add_argument("--package-dir", type=Path, required=True)
        subparser.add_argument("--provenance-path", type=Path)
        subparser.add_argument("--expected-commit", default=os.environ.get("PGT_RELEASE_CANDIDATE_COMMIT"))
        subparser.add_argument("--expected-run-id", default=os.environ.get("PGT_EXPECTED_RUN_ID"))
        subparser.add_argument("--expected-run-attempt", default=os.environ.get("PGT_EXPECTED_RUN_ATTEMPT"))
        subparser.add_argument("--expected-platform")
        subparser.add_argument("--expected-pg-major", type=int, default=18)
        subparser.add_argument("--expected-pg-minor", type=int)
        subparser.add_argument("--max-glibc")
        subparser.add_argument("--expected-profile", default="release")
        subparser.add_argument("--expected-instrumentation", default="none")
        subparser.add_argument("--require-feature", action="append", default=[])
        subparser.add_argument(
            "--forbid-feature",
            action="append",
            default=["e2e-unsafe-test-hooks", "pg_test"],
        )
        subparser.add_argument("--expected-extension-version")

    verify_p = sub.add_parser("verify", help="Verify candidate provenance and compiled binary identity")
    add_verify_args(verify_p)

    img_p = sub.add_parser("verify-pgvector-image", help="Verify built pgvector image matches verified provenance")
    img_p.add_argument("--image", required=True)
    add_verify_args(img_p, "--expected-pgvector-version")

    ts_p = sub.add_parser("verify-timescaledb-image", help="Verify built TimescaleDB image matches verified provenance")
    ts_p.add_argument("--image", required=True)
    add_verify_args(ts_p, "--expected-timescaledb-version")

    e2e_p = sub.add_parser("verify-e2e-image", help="Verify stock PostgreSQL E2E image matches verified provenance")
    e2e_p.add_argument("--image", required=True)
    add_verify_args(e2e_p)

    args = parser.parse_args(argv)
    if args.command == "emit":
        commit = args.candidate_commit or _git_output(args.repo_root.resolve(), "rev-parse", "HEAD")
        pg_version_text = args.pg_version_text or _detect_pg_version_text(args.pg_config)
        features = [part.strip() for part in args.features.split(",") if part.strip()]
        provenance = emit_provenance(
            package_dir=args.package_dir,
            candidate_commit=commit,
            features=features,
            cargo_profile=args.cargo_profile,
            pg_version_text=pg_version_text,
            build_host=args.build_host,
            instrumentation=args.instrumentation,
            run_id=args.run_id,
            run_attempt=args.run_attempt,
            output_path=args.output,
            require_clean_repo=args.repo_root.resolve() if args.require_clean else None,
        )
        print(
            f"Verified provenance emitted: commit={provenance['candidate_commit'][:12]} "
            f"platform={provenance['platform']} max_glibc={provenance['elf']['max_glibc']} "
            f"digest={provenance['payload_digest'][:12]}"
        )
        return 0

    provenance = verify_provenance(
        package_dir=args.package_dir,
        provenance_path=args.provenance_path,
        expected_commit=args.expected_commit or None,
        expected_run_id=args.expected_run_id or None,
        expected_run_attempt=args.expected_run_attempt or None,
        expected_platform=args.expected_platform,
        expected_pg_major=args.expected_pg_major,
        expected_pg_minor=args.expected_pg_minor,
        max_glibc=args.max_glibc,
        expected_profile=args.expected_profile,
        expected_instrumentation=args.expected_instrumentation,
        required_features=args.require_feature,
        forbidden_features=args.forbid_feature,
        expected_extension_version=args.expected_extension_version,
    )
    if args.command == "verify-pgvector-image":
        img_result = verify_pgvector_image(
            image=args.image,
            provenance=provenance,
            expected_pgvector_version=args.expected_pgvector_version,
            expected_pg_major=args.expected_pg_major,
            platform=args.expected_platform,
        )
        print(
            f"Pgvector image identity OK: image={args.image} pgvector={img_result['pgvector_version']} "
            f"files={img_result['verified_files']} digest={img_result['payload_digest'][:12]}"
        )
        return 0
    if args.command == "verify-timescaledb-image":
        img_result = verify_timescaledb_image(
            image=args.image,
            provenance=provenance,
            expected_timescaledb_version=args.expected_timescaledb_version,
            expected_pg_major=args.expected_pg_major,
            platform=args.expected_platform,
        )
        print(
            f"TimescaleDB image identity OK: image={args.image} timescaledb={img_result['timescaledb_version']} "
            f"files={img_result['verified_files']} digest={img_result['payload_digest'][:12]}"
        )
        return 0
    if args.command == "verify-e2e-image":
        img_result = verify_pgtrickle_image(
            image=args.image,
            provenance=provenance,
            expected_pg_major=args.expected_pg_major,
            platform=args.expected_platform,
        )
        print(
            f"E2E image identity OK: image={args.image} pg_trickle={img_result['pg_trickle_version']} "
            f"files={img_result['verified_files']} digest={img_result['payload_digest'][:12]}"
        )
        return 0
    print(
        f"Candidate provenance OK: commit={provenance['candidate_commit'][:12]} "
        f"platform={provenance['platform']} pg={provenance['pg_config']['major']}.{provenance['pg_config']['minor']} "
        f"digest={provenance['payload_digest'][:12]}"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, RuntimeError, json.JSONDecodeError, subprocess.CalledProcessError) as exc:
        print(f"ERROR: candidate provenance check failed: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)

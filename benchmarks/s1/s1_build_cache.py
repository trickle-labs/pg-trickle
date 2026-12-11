#!/usr/bin/env python3
"""Provenance-verified S1 SDK caching and per-stage build instrumentation."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


SCHEMA_VERSION = 1
DEFAULT_TRUSTED_REPOSITORY = "trickle-labs/pg-trickle"
_FROM_PINNED_RE = re.compile(r"^FROM\s+([^\s@]+@(sha256:[0-9a-f]{64}))\s*$", re.M)
_RUST_VERSION_RE = re.compile(r"--default-toolchain\s+([0-9]+\.[0-9]+\.[0-9]+)\b")
_PGRX_VERSION_RE = re.compile(r"cargo-pgrx\s+--version\s+([0-9]+\.[0-9]+\.[0-9]+)\b")
_PG_VERSION_RE = re.compile(r"PostgreSQL\s+([0-9]+)\.([0-9]+)\b")
_APT_INSTALL_RE = re.compile(r"apt-get install -y --no-install-recommends\s+(.*?)\s*&&", re.S)
_STAGE_STEP_RE = re.compile(r"^#(\d+)\s+\[([^\s\]]+)\s+(\d+/\d+)\]\s+(.*)$")
_DONE_RE = re.compile(r"^#(\d+)\s+DONE\s+([0-9.]+)s\s*$")
_CACHED_RE = re.compile(r"^#(\d+)\s+CACHED\s*$")
_STEP_TS_RE = re.compile(r"^#(\d+)\s+([0-9.]+)\s+(.*)$")

_SDK_MANIFEST_MARKER = "---S1_SDK_MANIFEST---"
_SDK_UNAME_MARKER = "---S1_SDK_UNAME---"
_SDK_RUSTC_MARKER = "---S1_SDK_RUSTC---"
_SDK_PGRX_MARKER = "---S1_SDK_PGRX---"
_SDK_PG_MARKER = "---S1_SDK_PG_CONFIG---"


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical_sha256(obj: object) -> str:
    encoded = json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(json.dumps(payload, indent=2) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


def _assert_regular_non_symlink(path: Path, label: str) -> None:
    if path.is_symlink():
        raise ValueError(f"{label} must not be a symlink: {path}")
    if not path.is_file():
        raise ValueError(f"missing {label}: {path}")


def compute_sdk_contract(
    root: Path,
    *,
    expected_arch: str = "aarch64",
    expected_platform: str = "linux/arm64",
) -> dict[str, Any]:
    """Build a fail-closed content-addressed contract from S1 SDK inputs."""
    sdk_dockerfile = root / "benchmarks/s1/Dockerfile.arm64-sdk"
    dockerignore = root / "benchmarks/s1/Dockerfile.dockerignore"
    _assert_regular_non_symlink(sdk_dockerfile, "SDK Dockerfile")
    _assert_regular_non_symlink(dockerignore, "S1 .dockerignore")

    text = sdk_dockerfile.read_text(encoding="utf-8")
    from_match = _FROM_PINNED_RE.search(text)
    if not from_match:
        raise ValueError("Dockerfile.arm64-sdk must pin FROM base image with @sha256 digest")
    base_image_ref = from_match.group(1)
    base_image_digest = from_match.group(2)
    pg_base_match = re.search(r"postgres:(([0-9]+)\.[0-9]+)-", base_image_ref)
    if not pg_base_match:
        raise ValueError(f"could not parse PostgreSQL version from pinned base image {base_image_ref!r}")
    pg_version = pg_base_match.group(1)
    pg_major = pg_base_match.group(2)

    rust_match = _RUST_VERSION_RE.search(text)
    if not rust_match:
        raise ValueError("Dockerfile.arm64-sdk must pin --default-toolchain <version>")
    rust_version = rust_match.group(1)

    pgrx_match = _PGRX_VERSION_RE.search(text)
    if not pgrx_match:
        raise ValueError("Dockerfile.arm64-sdk must pin cargo-pgrx --version <version>")
    pgrx_version = pgrx_match.group(1)

    apt_match = _APT_INSTALL_RE.search(text)
    if not apt_match:
        raise ValueError("Dockerfile.arm64-sdk is missing apt-get install package list")
    apt_tokens = [tok.strip() for tok in apt_match.group(1).replace("\\\n", " ").split() if tok.strip()]
    if "postgresql-server-dev-18" not in apt_tokens:
        raise ValueError("Dockerfile.arm64-sdk must install postgresql-server-dev-18")

    contract_inputs = {
        "schema_version": SCHEMA_VERSION,
        "dockerfile_path": "benchmarks/s1/Dockerfile.arm64-sdk",
        "dockerfile_sha256": _sha256_file(sdk_dockerfile),
        "dockerignore_sha256": _sha256_file(dockerignore),
        "base_image_ref": base_image_ref,
        "base_image_digest": base_image_digest,
        "expected_platform": expected_platform,
        "expected_arch": expected_arch,
        "pg_version": pg_version,
        "pg_major": pg_major,
        "rust_version": rust_version,
        "pgrx_version": pgrx_version,
        "apt_packages": sorted(apt_tokens),
    }
    return {
        **contract_inputs,
        "sdk_input_digest": _canonical_sha256(contract_inputs),
    }


def verify_sdk_cache_files(
    cache_dir: Path,
    contract: dict[str, Any],
    *,
    expected_repository: str = DEFAULT_TRUSTED_REPOSITORY,
) -> dict[str, Any]:
    """Validate cached SDK provenance and tarball integrity before docker load."""
    prov_path = cache_dir / "sdk-provenance.json"
    tar_path = cache_dir / "s1-arm64-sdk.tar.zst"
    _assert_regular_non_symlink(prov_path, "SDK cache provenance")
    _assert_regular_non_symlink(tar_path, "SDK cache tarball")

    provenance = json.loads(prov_path.read_text(encoding="utf-8"))
    if not isinstance(provenance, dict) or provenance.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("invalid or unsupported SDK provenance schema")

    for field in (
        "sdk_input_digest",
        "dockerfile_sha256",
        "dockerignore_sha256",
        "base_image_ref",
        "base_image_digest",
        "expected_platform",
        "expected_arch",
        "pg_version",
        "pg_major",
        "rust_version",
        "pgrx_version",
        "apt_packages",
    ):
        if provenance.get(field) != contract.get(field):
            raise ValueError(
                f"stale/mismatched SDK cache {field}: expected {contract.get(field)!r}, got {provenance.get(field)!r}"
            )

    trust = provenance.get("trust_context")
    if not isinstance(trust, dict):
        raise ValueError("SDK cache provenance is missing trust_context")
    if trust.get("is_fork") is not False:
        raise ValueError("refusing SDK cache produced by forked/untrusted repository")
    if expected_repository and trust.get("repository") != expected_repository:
        raise ValueError(
            f"SDK cache repository mismatch: expected {expected_repository!r}, got {trust.get('repository')!r}"
        )

    image_id = provenance.get("image_id")
    manifest_sha = provenance.get("sdk_manifest_sha256")
    if not isinstance(image_id, str) or not image_id.startswith("sha256:"):
        raise ValueError(f"invalid SDK provenance image_id: {image_id!r}")
    if not isinstance(manifest_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", manifest_sha):
        raise ValueError(f"invalid SDK provenance sdk_manifest_sha256: {manifest_sha!r}")

    expected_bytes = provenance.get("tarball_bytes")
    expected_sha = provenance.get("tarball_sha256")
    actual_bytes = tar_path.stat().st_size
    if actual_bytes <= 0 or actual_bytes != expected_bytes:
        raise ValueError(f"SDK tarball size mismatch: expected {expected_bytes!r}, got {actual_bytes}")
    actual_sha = _sha256_file(tar_path)
    if actual_sha != expected_sha:
        raise ValueError(f"SDK tarball SHA-256 mismatch: expected {expected_sha!r}, got {actual_sha!r}")

    return provenance


def _split_marked_sections(output: str, markers: tuple[str, ...]) -> dict[str, str]:
    sections: dict[str, str] = {}
    current_key: str | None = None
    lines: list[str] = []
    for line in output.splitlines():
        if line in markers:
            if current_key is not None:
                sections[current_key] = "\n".join(lines)
            current_key = line
            lines = []
        elif current_key is not None:
            lines.append(line)
    if current_key is not None:
        sections[current_key] = "\n".join(lines)
    missing = [m for m in markers if m not in sections]
    if missing:
        raise ValueError(f"incomplete SDK runtime probe output; missing {missing}")
    return sections


def verify_sdk_runtime_output(
    *,
    inspect_output: str,
    runtime_output: str,
    contract: dict[str, Any],
    expected_provenance: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Verify loaded or freshly built SDK image identity and toolchain versions."""
    inspect_parts = inspect_output.strip().split()
    if len(inspect_parts) != 2:
        raise ValueError(f"unexpected docker image inspect output: {inspect_output!r}")
    image_id, platform = inspect_parts
    if platform != contract["expected_platform"]:
        raise ValueError(
            f"SDK image platform mismatch: expected {contract['expected_platform']!r}, got {platform!r}"
        )
    if expected_provenance is not None and image_id != expected_provenance.get("image_id"):
        raise ValueError(
            f"loaded SDK image ID mismatch: expected {expected_provenance.get('image_id')!r}, got {image_id!r}"
        )

    sections = _split_marked_sections(
        runtime_output,
        (
            _SDK_MANIFEST_MARKER,
            _SDK_UNAME_MARKER,
            _SDK_RUSTC_MARKER,
            _SDK_PGRX_MARKER,
            _SDK_PG_MARKER,
        ),
    )
    manifest_text = sections[_SDK_MANIFEST_MARKER]
    manifest_bytes = manifest_text.encode("utf-8")
    # Preserve trailing newline semantics if container output stripped only final join.
    if not manifest_text.endswith("\n") and manifest_text:
        manifest_bytes_with_nl = (manifest_text + "\n").encode("utf-8")
    else:
        manifest_bytes_with_nl = manifest_bytes
    manifest_sha = _sha256_bytes(manifest_bytes_with_nl)
    if expected_provenance is not None:
        exp_sha = expected_provenance.get("sdk_manifest_sha256")
        if manifest_sha != exp_sha and _sha256_bytes(manifest_bytes) != exp_sha:
            raise ValueError(
                f"SDK /sdk-manifest.txt SHA-256 mismatch: expected {exp_sha!r}, got {manifest_sha!r}"
            )

    uname_arch = sections[_SDK_UNAME_MARKER].strip()
    if uname_arch != contract["expected_arch"]:
        raise ValueError(
            f"SDK container uname -m mismatch: expected {contract['expected_arch']!r}, got {uname_arch!r}"
        )

    rustc_out = sections[_SDK_RUSTC_MARKER].strip()
    if f"rustc {contract['rust_version']} " not in f"{rustc_out} ":
        raise ValueError(f"SDK rustc version mismatch: expected {contract['rust_version']!r}, got {rustc_out!r}")

    pgrx_out = sections[_SDK_PGRX_MARKER].strip()
    if contract["pgrx_version"] not in pgrx_out:
        raise ValueError(
            f"SDK cargo-pgrx version mismatch: expected {contract['pgrx_version']!r}, got {pgrx_out!r}"
        )

    pg_out = sections[_SDK_PG_MARKER].strip()
    pg_match = _PG_VERSION_RE.search(pg_out)
    expected_pg_major = contract.get("pg_major") or str(contract["pg_version"]).split(".", 1)[0]
    if not pg_match or pg_match.group(1) != expected_pg_major:
        raise ValueError(f"SDK pg_config major mismatch: expected PostgreSQL {expected_pg_major}.x, got {pg_out!r}")
    if expected_provenance is not None and expected_provenance.get("pg_config_version"):
        if pg_out != expected_provenance["pg_config_version"]:
            raise ValueError(
                f"SDK pg_config version mismatch: expected {expected_provenance['pg_config_version']!r}, got {pg_out!r}"
            )

    return {
        "image_id": image_id,
        "platform": platform,
        "arch": uname_arch,
        "rust_version": contract["rust_version"],
        "pgrx_version": contract["pgrx_version"],
        "pg_version": f"{pg_match.group(1)}.{pg_match.group(2)}",
        "pg_major": pg_match.group(1),
        "pg_config_version": pg_out,
        "sdk_manifest_sha256": manifest_sha,
    }


def _probe_sdk_image(image_tag: str, platform: str) -> tuple[str, str]:
    inspect_proc = subprocess.run(
        ["docker", "image", "inspect", image_tag, "--format", "{{.Id}} {{.Os}}/{{.Architecture}}"],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    script = "\n".join(
        [
            f'printf "%s\\n" "{_SDK_MANIFEST_MARKER}"',
            "cat /sdk-manifest.txt",
            f'printf "%s\\n" "{_SDK_UNAME_MARKER}"',
            "uname -m",
            f'printf "%s\\n" "{_SDK_RUSTC_MARKER}"',
            "rustc -V",
            f'printf "%s\\n" "{_SDK_PGRX_MARKER}"',
            "cargo pgrx --version",
            f'printf "%s\\n" "{_SDK_PG_MARKER}"',
            "pg_config --version",
        ]
    )
    probe_proc = subprocess.run(
        ["docker", "run", "--rm", "--platform", platform, "--entrypoint", "sh", image_tag, "-eu", "-c", script],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return inspect_proc.stdout, probe_proc.stdout


def _probe_manifest_sha256(image_tag: str, platform: str) -> str:
    raw = subprocess.run(
        ["docker", "run", "--rm", "--platform", platform, "--entrypoint", "cat", image_tag, "/sdk-manifest.txt"],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ).stdout
    return _sha256_bytes(raw)


def _write_github_output(github_output: Path | None, values: dict[str, str]) -> None:
    if github_output is None:
        return
    with github_output.open("a", encoding="utf-8") as handle:
        for key, value in values.items():
            handle.write(f"{key}={value}\n")


def restore_sdk(
    *,
    cache_dir: Path,
    image_tag: str,
    contract: dict[str, Any],
    status_path: Path,
    expected_repository: str = DEFAULT_TRUSTED_REPOSITORY,
    strict_cache: bool = False,
) -> dict[str, Any]:
    """Attempt provenance-verified restore of S1 SDK; fail closed to fresh build."""
    started = time.monotonic()
    prov_path = cache_dir / "sdk-provenance.json"
    tar_path = cache_dir / "s1-arm64-sdk.tar.zst"
    if not prov_path.exists() and not tar_path.exists():
        status = {
            "status": "cold_miss",
            "cache_hit": False,
            "fallback_reason": "cache directory empty",
            "sdk_input_digest": contract["sdk_input_digest"],
            "restore_seconds": round(time.monotonic() - started, 3),
        }
        _atomic_write_json(status_path, status)
        if strict_cache:
            raise ValueError("strict cache mode: SDK cache miss")
        return status

    try:
        provenance = verify_sdk_cache_files(
            cache_dir,
            contract,
            expected_repository=expected_repository,
        )
        load_cmd = (
            f"zstd -dc {subprocess.list2cmdline([str(tar_path)])} | docker load"
        )
        completed = subprocess.run(
            ["bash", "-eu", "-o", "pipefail", "-c", load_cmd],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if completed.returncode != 0:
            raise RuntimeError(completed.stderr.strip() or f"docker load failed ({completed.returncode})")

        inspect_out, runtime_out = _probe_sdk_image(image_tag, contract["expected_platform"])
        verified = verify_sdk_runtime_output(
            inspect_output=inspect_out,
            runtime_output=runtime_out,
            contract=contract,
            expected_provenance=provenance,
        )
        actual_manifest_sha = _probe_manifest_sha256(image_tag, contract["expected_platform"])
        if actual_manifest_sha != provenance["sdk_manifest_sha256"]:
            raise ValueError(
                f"exact /sdk-manifest.txt SHA-256 mismatch: expected {provenance['sdk_manifest_sha256']}, got {actual_manifest_sha}"
            )
    except Exception as exc:
        subprocess.run(["docker", "image", "rm", "-f", image_tag], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        status = {
            "status": "cold_fallback",
            "cache_hit": False,
            "fallback_reason": str(exc),
            "sdk_input_digest": contract["sdk_input_digest"],
            "restore_seconds": round(time.monotonic() - started, 3),
        }
        _atomic_write_json(status_path, status)
        if strict_cache:
            raise
        return status

    status = {
        "status": "warm_cache_verified",
        "cache_hit": True,
        "fallback_reason": None,
        "sdk_input_digest": contract["sdk_input_digest"],
        "image_id": verified["image_id"],
        "tarball_bytes": provenance["tarball_bytes"],
        "tarball_sha256": provenance["tarball_sha256"],
        "sdk_manifest_sha256": actual_manifest_sha,
        "restore_seconds": round(time.monotonic() - started, 3),
    }
    _atomic_write_json(status_path, status)
    return status


def save_sdk(
    *,
    cache_dir: Path,
    image_tag: str,
    contract: dict[str, Any],
    repository: str,
    is_fork: bool,
    ref_name: str,
    event_name: str,
    status_path: Path | None = None,
    expected_repository: str = DEFAULT_TRUSTED_REPOSITORY,
) -> dict[str, Any]:
    """Save freshly built S1 SDK and provenance when repository trust holds."""
    if is_fork or (expected_repository and repository != expected_repository):
        result = {
            "saved": False,
            "reason": "untrusted_or_fork_repository",
            "repository": repository,
            "is_fork": is_fork,
        }
        if status_path is not None and status_path.is_file():
            existing = json.loads(status_path.read_text(encoding="utf-8"))
            existing["cache_save"] = result
            _atomic_write_json(status_path, existing)
        return result

    started = time.monotonic()
    inspect_out, runtime_out = _probe_sdk_image(image_tag, contract["expected_platform"])
    verified = verify_sdk_runtime_output(
        inspect_output=inspect_out,
        runtime_output=runtime_out,
        contract=contract,
    )
    manifest_sha = _probe_manifest_sha256(image_tag, contract["expected_platform"])

    cache_dir.mkdir(parents=True, exist_ok=True)
    tar_path = cache_dir / "s1-arm64-sdk.tar.zst"
    tmp_tar = cache_dir / f".s1-arm64-sdk-{os.getpid()}.tar.zst"
    try:
        save_cmd = (
            f"docker save {subprocess.list2cmdline([image_tag])} | zstd -T0 -3 -q -o {subprocess.list2cmdline([str(tmp_tar)])}"
        )
        subprocess.run(["bash", "-eu", "-o", "pipefail", "-c", save_cmd], check=True)
        os.replace(tmp_tar, tar_path)
    finally:
        tmp_tar.unlink(missing_ok=True)

    tarball_bytes = tar_path.stat().st_size
    tarball_sha256 = _sha256_file(tar_path)
    provenance = {
        **contract,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "image_tag": image_tag,
        "image_id": verified["image_id"],
        "pg_config_version": verified["pg_config_version"],
        "sdk_manifest_sha256": manifest_sha,
        "tarball_bytes": tarball_bytes,
        "tarball_sha256": tarball_sha256,
        "trust_context": {
            "repository": repository,
            "is_fork": is_fork,
            "ref": ref_name,
            "event_name": event_name,
        },
    }
    _atomic_write_json(cache_dir / "sdk-provenance.json", provenance)
    save_seconds = round(time.monotonic() - started, 3)
    result = {
        "saved": True,
        "save_seconds": save_seconds,
        "tarball_bytes": tarball_bytes,
        "tarball_sha256": tarball_sha256,
        "image_id": verified["image_id"],
    }
    if status_path is not None and status_path.is_file():
        existing = json.loads(status_path.read_text(encoding="utf-8"))
        existing["cache_save"] = result
        _atomic_write_json(status_path, existing)
    return result


def parse_buildkit_log(log_text: str) -> dict[str, Any]:
    """Extract per-stage durations and cache status from BuildKit output."""
    step_stage: dict[str, str] = {}
    stage_done: dict[str, float] = {}
    cached_steps = 0
    executed_steps = 0
    step_events: dict[str, list[tuple[float, str]]] = {}

    for raw in log_text.splitlines():
        m_stage = _STAGE_STEP_RE.match(raw)
        if m_stage:
            step_id, stage_name, _, _ = m_stage.groups()
            step_stage[step_id] = stage_name
            continue
        m_cached = _CACHED_RE.match(raw)
        if m_cached:
            cached_steps += 1
            continue
        m_done = _DONE_RE.match(raw)
        if m_done:
            step_id, secs = m_done.groups()
            stage = step_stage.get(step_id)
            if stage:
                stage_done[stage] = round(stage_done.get(stage, 0.0) + float(secs), 3)
                executed_steps += 1
            continue
        m_ts = _STEP_TS_RE.match(raw)
        if m_ts:
            step_id, ts_str, msg = m_ts.groups()
            step_events.setdefault(step_id, []).append((float(ts_str), msg))

    trickle_breakdown: dict[str, float] = {}
    for step_id, stage in step_stage.items():
        if stage != "trickle":
            continue
        events = step_events.get(step_id, [])
        if not events:
            continue
        start_ts = events[0][0]
        compile_crate_ts: float | None = None
        finished_ts: float | None = None
        for ts, msg in events:
            if compile_crate_ts is None and "Compiling pg_trickle " in msg:
                compile_crate_ts = ts
            if finished_ts is None and "Finished `release` profile" in msg:
                finished_ts = ts
        if compile_crate_ts is not None:
            trickle_breakdown["deps_and_fetch_seconds"] = round(max(0.0, compile_crate_ts - start_ts), 3)
        if compile_crate_ts is not None and finished_ts is not None:
            trickle_breakdown["crate_compile_and_link_seconds"] = round(
                max(0.0, finished_ts - compile_crate_ts), 3
            )

    return {
        "stage_seconds": stage_done,
        "trickle_breakdown": trickle_breakdown,
        "cached_steps": cached_steps,
        "executed_steps": executed_steps,
    }


def _read_proc_cpu_totals() -> tuple[int, int] | None:
    stat_path = Path("/proc/stat")
    if not stat_path.is_file():
        return None
    for line in stat_path.read_text(encoding="utf-8").splitlines():
        if line.startswith("cpu "):
            parts = [int(tok) for tok in line.split()[1:]]
            idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
            total = sum(parts)
            return total, idle
    return None


def _read_proc_mem_used_mib() -> tuple[float, float] | None:
    mem_path = Path("/proc/meminfo")
    if not mem_path.is_file():
        return None
    fields: dict[str, int] = {}
    for line in mem_path.read_text(encoding="utf-8").splitlines():
        if ":" not in line:
            continue
        key, rest = line.split(":", 1)
        val_tok = rest.strip().split()[0]
        if val_tok.isdigit():
            fields[key] = int(val_tok)
    if "MemTotal" not in fields:
        return None
    total_kib = fields["MemTotal"]
    avail_kib = fields.get("MemAvailable", fields.get("MemFree", 0))
    used_mib = (total_kib - avail_kib) / 1024.0
    total_mib = total_kib / 1024.0
    return round(used_mib, 1), round(total_mib, 1)


def run_measured_build(
    *,
    phase: str,
    cmd: list[str],
    log_path: Path,
    metrics_path: Path,
    sample_interval_s: float = 1.0,
) -> dict[str, Any]:
    """Run a build command with 1Hz host CPU/memory sampling and BuildKit parsing."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    stop_event = threading.Event()
    cpu_samples: list[float] = []
    mem_used_samples: list[float] = []
    mem_total_mib: float | None = None

    def sampler() -> None:
        nonlocal mem_total_mib
        prev_cpu = _read_proc_cpu_totals()
        initial_mem = _read_proc_mem_used_mib()
        if initial_mem is not None:
            mem_used_samples.append(initial_mem[0])
            mem_total_mib = initial_mem[1]
        while not stop_event.wait(sample_interval_s):
            cur_cpu = _read_proc_cpu_totals()
            if prev_cpu is not None and cur_cpu is not None:
                dt = cur_cpu[0] - prev_cpu[0]
                di = cur_cpu[1] - prev_cpu[1]
                if dt > 0:
                    cpu_samples.append(round(100.0 * (dt - di) / dt, 1))
            prev_cpu = cur_cpu
            mem = _read_proc_mem_used_mib()
            if mem is not None:
                mem_used_samples.append(mem[0])
                mem_total_mib = mem[1]

    thread = threading.Thread(target=sampler, daemon=True)
    started = time.monotonic()
    thread.start()
    try:
        with log_path.open("w", encoding="utf-8") as log_handle:
            proc = subprocess.run(
                cmd,
                check=False,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                text=True,
            )
    finally:
        stop_event.set()
        thread.join(timeout=2.0)
    duration = round(time.monotonic() - started, 3)

    log_text = log_path.read_text(encoding="utf-8", errors="replace")
    parsed = parse_buildkit_log(log_text)
    metrics = {
        "phase": phase,
        "command": cmd,
        "exit_code": proc.returncode,
        "wall_seconds": duration,
        "cpu_utilization_pct": {
            "samples": len(cpu_samples),
            "avg": round(sum(cpu_samples) / len(cpu_samples), 1) if cpu_samples else None,
            "peak": max(cpu_samples) if cpu_samples else None,
        },
        "memory_used_mib": {
            "samples": len(mem_used_samples),
            "total_mib": mem_total_mib,
            "avg": round(sum(mem_used_samples) / len(mem_used_samples), 1) if mem_used_samples else None,
            "peak": max(mem_used_samples) if mem_used_samples else None,
        },
        "buildkit": parsed,
    }
    _atomic_write_json(metrics_path, metrics)
    if proc.returncode != 0:
        tail = "\n".join(log_text.splitlines()[-100:])
        print(tail, file=sys.stderr, flush=True)
        raise RuntimeError(f"build phase {phase!r} failed with exit code {proc.returncode}")
    return metrics


def summarize_run(
    *,
    evidence_dir: Path,
    qualification_dir: Path,
    output_path: Path,
    cargo_build_jobs: int = 4,
    aux_cargo_build_jobs: int = 2,
) -> dict[str, Any]:
    """Assemble S1 build timings separately from workload execution metrics."""
    def load_optional(path: Path) -> dict[str, Any] | None:
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
        return None

    sdk_status = load_optional(evidence_dir / "sdk-cache-status.json")
    build_phases: dict[str, Any] = {}
    total_build_seconds = 0.0
    for phase in ("sdk", "control", "candidate"):
        m = load_optional(evidence_dir / f"build-{phase}-metrics.json")
        if m is not None:
            build_phases[phase] = m
            total_build_seconds += float(m.get("wall_seconds", 0.0))
    if sdk_status and sdk_status.get("cache_hit"):
        total_build_seconds += float(sdk_status.get("restore_seconds", 0.0))
    elif sdk_status and sdk_status.get("cache_save", {}).get("saved"):
        total_build_seconds += float(sdk_status["cache_save"].get("save_seconds", 0.0))

    workloads: dict[str, Any] = {}
    for label in ("control-300", "candidate-300"):
        summary = load_optional(qualification_dir / label / "summary.json")
        if summary is not None:
            workloads[label] = {
                "cases_per_minute": summary.get("cases_per_minute"),
                "due_p95_seconds": summary.get("due_p95_seconds"),
                "peak_memory_bytes": summary.get("peak_memory_bytes"),
                "admissions": summary.get("admissions"),
                "s1_result": summary.get("s1_result"),
            }

    payload = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "build_options": {
            "cargo_profile": "release",
            "lto": "fat",
            "codegen_units": 1,
            "pg_version": "18.4",
            "rust_version": "1.98.0",
            "pgrx_version": "0.18.0",
            "s1_cargo_build_jobs": cargo_build_jobs,
            "s1_aux_cargo_build_jobs": aux_cargo_build_jobs,
        },
        "sdk_cache": sdk_status,
        "build_phases": build_phases,
        "total_build_seconds": round(total_build_seconds, 3),
        # Strictly separated from build timings; build speedups never prove faster product throughput.
        "workload_execution": workloads,
    }
    _atomic_write_json(output_path, payload)
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    contract_p = sub.add_parser("sdk-contract", help="Compute content-addressed S1 SDK input contract")
    contract_p.add_argument("--root", type=Path, default=Path.cwd())
    contract_p.add_argument("--expected-arch", default="aarch64")
    contract_p.add_argument("--expected-platform", default="linux/arm64")
    contract_p.add_argument("--output", type=Path, required=True)
    contract_p.add_argument("--github-output", type=Path)

    restore_p = sub.add_parser("restore-sdk", help="Restore and verify cached S1 SDK or fail closed to rebuild")
    restore_p.add_argument("--cache-dir", type=Path, required=True)
    restore_p.add_argument("--image-tag", default="s1-arm64-sdk:qualification")
    restore_p.add_argument("--contract-json", type=Path, required=True)
    restore_p.add_argument("--status-path", type=Path, required=True)
    restore_p.add_argument("--expected-repository", default=DEFAULT_TRUSTED_REPOSITORY)
    restore_p.add_argument("--strict-cache", action="store_true")
    restore_p.add_argument("--github-output", type=Path)

    save_p = sub.add_parser("save-sdk", help="Save freshly built S1 SDK with provenance")
    save_p.add_argument("--cache-dir", type=Path, required=True)
    save_p.add_argument("--image-tag", default="s1-arm64-sdk:qualification")
    save_p.add_argument("--contract-json", type=Path, required=True)
    save_p.add_argument("--repository", required=True)
    save_p.add_argument("--is-fork", default="false")
    save_p.add_argument("--ref-name", default="")
    save_p.add_argument("--event-name", default="")
    save_p.add_argument("--status-path", type=Path)
    save_p.add_argument("--expected-repository", default=DEFAULT_TRUSTED_REPOSITORY)
    save_p.add_argument("--github-output", type=Path)

    build_p = sub.add_parser("run-measured-build", help="Run docker build with CPU/memory/stage instrumentation")
    build_p.add_argument("--phase", required=True)
    build_p.add_argument("--log", type=Path, required=True)
    build_p.add_argument("--metrics", type=Path, required=True)
    build_p.add_argument("cmd", nargs=argparse.REMAINDER)

    sum_p = sub.add_parser("summarize-run", help="Summarize S1 build timings separately from workload execution")
    sum_p.add_argument("--evidence-dir", type=Path, required=True)
    sum_p.add_argument("--qualification-dir", type=Path, required=True)
    sum_p.add_argument("--output", type=Path, required=True)
    sum_p.add_argument("--cargo-build-jobs", type=int, default=4)
    sum_p.add_argument("--aux-cargo-build-jobs", type=int, default=2)

    args = parser.parse_args(argv)
    if args.command == "sdk-contract":
        contract = compute_sdk_contract(
            args.root.resolve(),
            expected_arch=args.expected_arch,
            expected_platform=args.expected_platform,
        )
        _atomic_write_json(args.output.resolve(), contract)
        _write_github_output(args.github_output, {"sdk_input_digest": contract["sdk_input_digest"]})
        print(f"S1 SDK input contract: digest={contract['sdk_input_digest'][:16]} base={contract['base_image_digest'][:19]}")
        return 0

    if args.command == "restore-sdk":
        contract = json.loads(args.contract_json.read_text(encoding="utf-8"))
        status = restore_sdk(
            cache_dir=args.cache_dir.resolve(),
            image_tag=args.image_tag,
            contract=contract,
            status_path=args.status_path.resolve(),
            expected_repository=args.expected_repository,
            strict_cache=args.strict_cache,
        )
        _write_github_output(
            args.github_output,
            {
                "sdk_cache_hit": "true" if status["cache_hit"] else "false",
                "sdk_cache_status": status["status"],
            },
        )
        print(json.dumps(status))
        return 0

    if args.command == "save-sdk":
        contract = json.loads(args.contract_json.read_text(encoding="utf-8"))
        is_fork = str(args.is_fork).strip().lower() == "true"
        result = save_sdk(
            cache_dir=args.cache_dir.resolve(),
            image_tag=args.image_tag,
            contract=contract,
            repository=args.repository,
            is_fork=is_fork,
            ref_name=args.ref_name,
            event_name=args.event_name,
            status_path=args.status_path.resolve() if args.status_path else None,
            expected_repository=args.expected_repository,
        )
        _write_github_output(
            args.github_output,
            {"should_save": "true" if result.get("saved") else "false"},
        )
        print(json.dumps(result))
        return 0

    if args.command == "run-measured-build":
        cmd = list(args.cmd)
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        if not cmd:
            parser.error("run-measured-build requires a command after --")
        metrics = run_measured_build(
            phase=args.phase,
            cmd=cmd,
            log_path=args.log.resolve(),
            metrics_path=args.metrics.resolve(),
        )
        print(
            f"S1 build phase {args.phase}: wall={metrics['wall_seconds']}s "
            f"cpu_avg={metrics['cpu_utilization_pct']['avg']} "
            f"mem_peak_mib={metrics['memory_used_mib']['peak']}"
        )
        return 0

    if args.command == "summarize-run":
        summary = summarize_run(
            evidence_dir=args.evidence_dir.resolve(),
            qualification_dir=args.qualification_dir.resolve(),
            output_path=args.output.resolve(),
            cargo_build_jobs=args.cargo_build_jobs,
            aux_cargo_build_jobs=args.aux_cargo_build_jobs,
        )
        print(f"S1 build summary written: total_build_seconds={summary['total_build_seconds']}")
        return 0

    return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, RuntimeError, json.JSONDecodeError, subprocess.CalledProcessError) as exc:
        print(f"ERROR: s1_build_cache failed: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)

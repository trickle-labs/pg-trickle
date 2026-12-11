#!/usr/bin/env python3
"""Unit and negative-control tests for S1 SDK cache provenance and build instrumentation."""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import s1_build_cache  # noqa: E402


REPO_ROOT = Path(__file__).resolve().parent.parent.parent


class S1BuildCacheTests(unittest.TestCase):
    def _sample_runtime_output(self, manifest_text: str = "Linux arm64\ntoolchain-manifest\n") -> tuple[str, str, str]:
        manifest_sha = hashlib.sha256(manifest_text.encode("utf-8")).hexdigest()
        runtime = "\n".join(
            [
                s1_build_cache._SDK_MANIFEST_MARKER,
                manifest_text.rstrip("\n"),
                s1_build_cache._SDK_UNAME_MARKER,
                "aarch64",
                s1_build_cache._SDK_RUSTC_MARKER,
                "rustc 1.98.0 (88d9e1234 2026-10-01)",
                s1_build_cache._SDK_PGRX_MARKER,
                "cargo-pgrx 0.18.0",
                s1_build_cache._SDK_PG_MARKER,
                "PostgreSQL 18.7 (Debian 18.7-1.pgdg12+5)",
            ]
        )
        return "sha256:" + "a" * 64 + " linux/arm64\n", runtime, manifest_sha

    def _write_valid_cache(self, cache_dir: Path, contract: dict, *, repository: str = "trickle-labs/pg-trickle", is_fork: bool = False) -> dict:
        cache_dir.mkdir(parents=True, exist_ok=True)
        tar_path = cache_dir / "s1-arm64-sdk.tar.zst"
        tar_bytes = b"mock-zstd-sdk-tarball-content"
        tar_path.write_bytes(tar_bytes)
        _, _, manifest_sha = self._sample_runtime_output()
        prov = {
            **contract,
            "created_at": "2026-12-07T07:00:00+00:00",
            "image_tag": "s1-arm64-sdk:qualification",
            "image_id": "sha256:" + "a" * 64,
            "pg_config_version": "PostgreSQL 18.7 (Debian 18.7-1.pgdg12+5)",
            "sdk_manifest_sha256": manifest_sha,
            "tarball_bytes": len(tar_bytes),
            "tarball_sha256": hashlib.sha256(tar_bytes).hexdigest(),
            "trust_context": {
                "repository": repository,
                "is_fork": is_fork,
                "ref": "refs/heads/main",
                "event_name": "workflow_dispatch",
            },
        }
        (cache_dir / "sdk-provenance.json").write_text(json.dumps(prov, indent=2), encoding="utf-8")
        return prov

    def test_real_sdk_contract_pins_versions_and_digest(self) -> None:
        contract = s1_build_cache.compute_sdk_contract(REPO_ROOT)
        self.assertEqual(contract["expected_platform"], "linux/arm64")
        self.assertEqual(contract["expected_arch"], "aarch64")
        self.assertEqual(contract["pg_version"], "18.4")
        self.assertEqual(contract["pg_major"], "18")
        self.assertEqual(contract["rust_version"], "1.98.0")
        self.assertEqual(contract["pgrx_version"], "0.18.0")
        self.assertTrue(contract["base_image_digest"].startswith("sha256:"))
        self.assertIn("postgresql-server-dev-18", contract["apt_packages"])
        self.assertEqual(len(contract["sdk_input_digest"]), 64)

    def test_unpinned_base_image_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            s1_dir = root / "benchmarks/s1"
            s1_dir.mkdir(parents=True)
            (s1_dir / "Dockerfile.arm64-sdk").write_text(
                "FROM postgres:18.4-bookworm\n"
                "RUN apt-get update && apt-get install -y --no-install-recommends postgresql-server-dev-18 &&\n"
                "RUN curl https://sh.rustup.rs | sh -s -- -y --default-toolchain 1.98.0\n"
                "RUN cargo install --locked cargo-pgrx --version 0.18.0\n",
                encoding="utf-8",
            )
            (s1_dir / "Dockerfile.dockerignore").write_text("**\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "must pin FROM base image"):
                s1_build_cache.compute_sdk_contract(root)

    def test_cache_file_verification_accepts_valid_and_rejects_stale_tampered_symlink_or_fork(self) -> None:
        contract = s1_build_cache.compute_sdk_contract(REPO_ROOT)
        with tempfile.TemporaryDirectory() as tmp:
            cache_dir = Path(tmp) / "sdk"
            self._write_valid_cache(cache_dir, contract)
            verified = s1_build_cache.verify_sdk_cache_files(cache_dir, contract)
            self.assertEqual(verified["sdk_input_digest"], contract["sdk_input_digest"])

            # Stale Dockerfile / input digest
            stale_contract = dict(contract, dockerfile_sha256="f" * 64, sdk_input_digest="e" * 64)
            with self.assertRaisesRegex(ValueError, "stale/mismatched SDK cache"):
                s1_build_cache.verify_sdk_cache_files(cache_dir, stale_contract)

            # Untrusted fork repository provenance
            self._write_valid_cache(cache_dir, contract, is_fork=True)
            with self.assertRaisesRegex(ValueError, "forked/untrusted"):
                s1_build_cache.verify_sdk_cache_files(cache_dir, contract)

            self._write_valid_cache(cache_dir, contract, repository="attacker/pg-trickle", is_fork=False)
            with self.assertRaisesRegex(ValueError, "repository mismatch"):
                s1_build_cache.verify_sdk_cache_files(cache_dir, contract)

            # Tampered tarball
            self._write_valid_cache(cache_dir, contract)
            (cache_dir / "s1-arm64-sdk.tar.zst").write_bytes(b"corrupted-tarball-payload-xx")
            with self.assertRaisesRegex(ValueError, "tarball"):
                s1_build_cache.verify_sdk_cache_files(cache_dir, contract)

            # Symlink rejection
            (cache_dir / "s1-arm64-sdk.tar.zst").unlink()
            (cache_dir / "other.tar").write_bytes(b"mock-zstd-sdk-tarball-content")
            (cache_dir / "s1-arm64-sdk.tar.zst").symlink_to(cache_dir / "other.tar")
            with self.assertRaisesRegex(ValueError, "must not be a symlink"):
                s1_build_cache.verify_sdk_cache_files(cache_dir, contract)

    def test_runtime_verification_rejects_wrong_arch_toolchain_pg_or_manifest(self) -> None:
        contract = s1_build_cache.compute_sdk_contract(REPO_ROOT)
        inspect_ok, runtime_ok, manifest_sha = self._sample_runtime_output()
        prov = {
            "image_id": "sha256:" + "a" * 64,
            "pg_config_version": "PostgreSQL 18.7 (Debian 18.7-1.pgdg12+5)",
            "sdk_manifest_sha256": manifest_sha,
        }

        verified = s1_build_cache.verify_sdk_runtime_output(
            inspect_output=inspect_ok,
            runtime_output=runtime_ok,
            contract=contract,
            expected_provenance=prov,
        )
        self.assertEqual(verified["arch"], "aarch64")

        with self.assertRaisesRegex(ValueError, "platform mismatch"):
            s1_build_cache.verify_sdk_runtime_output(
                inspect_output="sha256:" + "a" * 64 + " linux/amd64\n",
                runtime_output=runtime_ok,
                contract=contract,
                expected_provenance=prov,
            )
        with self.assertRaisesRegex(ValueError, "uname -m mismatch"):
            s1_build_cache.verify_sdk_runtime_output(
                inspect_output=inspect_ok,
                runtime_output=runtime_ok.replace("aarch64", "x86_64"),
                contract=contract,
                expected_provenance=prov,
            )
        with self.assertRaisesRegex(ValueError, "rustc version mismatch"):
            s1_build_cache.verify_sdk_runtime_output(
                inspect_output=inspect_ok,
                runtime_output=runtime_ok.replace("rustc 1.98.0", "rustc 1.99.0"),
                contract=contract,
                expected_provenance=prov,
            )
        with self.assertRaisesRegex(ValueError, "cargo-pgrx version mismatch"):
            s1_build_cache.verify_sdk_runtime_output(
                inspect_output=inspect_ok,
                runtime_output=runtime_ok.replace("0.18.0", "0.19.0"),
                contract=contract,
                expected_provenance=prov,
            )
        with self.assertRaisesRegex(ValueError, "pg_config major mismatch"):
            s1_build_cache.verify_sdk_runtime_output(
                inspect_output=inspect_ok,
                runtime_output=runtime_ok.replace("PostgreSQL 18.7", "PostgreSQL 17.4"),
                contract=contract,
                expected_provenance=prov,
            )
        with self.assertRaisesRegex(ValueError, "pg_config version mismatch"):
            s1_build_cache.verify_sdk_runtime_output(
                inspect_output=inspect_ok,
                runtime_output=runtime_ok.replace("PostgreSQL 18.7", "PostgreSQL 18.6"),
                contract=contract,
                expected_provenance=prov,
            )
        with self.assertRaisesRegex(ValueError, "/sdk-manifest.txt SHA-256 mismatch"):
            s1_build_cache.verify_sdk_runtime_output(
                inspect_output=inspect_ok,
                runtime_output=runtime_ok.replace("Linux arm64", "Linux tampered"),
                contract=contract,
                expected_provenance=prov,
            )

    def test_restore_sdk_cold_warm_and_fail_closed_fallback(self) -> None:
        contract = s1_build_cache.compute_sdk_contract(REPO_ROOT)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache_dir = root / "cache"
            status_path = root / "status.json"

            # 1. Cold miss
            miss = s1_build_cache.restore_sdk(
                cache_dir=cache_dir,
                image_tag="s1-arm64-sdk:qualification",
                contract=contract,
                status_path=status_path,
            )
            self.assertEqual(miss["status"], "cold_miss")
            self.assertFalse(miss["cache_hit"])

            # 2. Incomplete cache (missing tarball) falls back cleanly
            cache_dir.mkdir(parents=True)
            (cache_dir / "sdk-provenance.json").write_text("{}", encoding="utf-8")
            with patch("s1_build_cache.subprocess.run", return_value=SimpleNamespace(returncode=0)) as run:
                fallback = s1_build_cache.restore_sdk(
                    cache_dir=cache_dir,
                    image_tag="s1-arm64-sdk:qualification",
                    contract=contract,
                    status_path=status_path,
                )
            self.assertEqual(fallback["status"], "cold_fallback")
            self.assertFalse(fallback["cache_hit"])
            self.assertIn("missing SDK cache tarball", fallback["fallback_reason"])
            self.assertEqual(run.call_args.args[0][:3], ["docker", "image", "rm"])

            # 3. Valid warm cache succeeds
            prov = self._write_valid_cache(cache_dir, contract)
            inspect_ok, runtime_ok, manifest_sha = self._sample_runtime_output()
            with patch("s1_build_cache.subprocess.run", return_value=SimpleNamespace(returncode=0, stdout="", stderr="")), patch(
                "s1_build_cache._probe_sdk_image", return_value=(inspect_ok, runtime_ok)
            ), patch(
                "s1_build_cache._probe_manifest_sha256", return_value=manifest_sha
            ):
                warm = s1_build_cache.restore_sdk(
                    cache_dir=cache_dir,
                    image_tag="s1-arm64-sdk:qualification",
                    contract=contract,
                    status_path=status_path,
                )
            self.assertEqual(warm["status"], "warm_cache_verified")
            self.assertTrue(warm["cache_hit"])
            self.assertEqual(warm["image_id"], prov["image_id"])

            # 4. Strict mode raises on bad cache
            (cache_dir / "s1-arm64-sdk.tar.zst").write_bytes(b"bad")
            with patch("s1_build_cache.subprocess.run", return_value=SimpleNamespace(returncode=0)):
                with self.assertRaises(ValueError):
                    s1_build_cache.restore_sdk(
                        cache_dir=cache_dir,
                        image_tag="s1-arm64-sdk:qualification",
                        contract=contract,
                        status_path=status_path,
                        strict_cache=True,
                    )

    def test_save_sdk_enforces_trust_separation(self) -> None:
        contract = s1_build_cache.compute_sdk_contract(REPO_ROOT)
        with tempfile.TemporaryDirectory() as tmp:
            cache_dir = Path(tmp) / "cache"
            for repo, is_fork in (
                ("trickle-labs/pg-trickle", True),
                ("someone-else/pg-trickle", False),
            ):
                res = s1_build_cache.save_sdk(
                    cache_dir=cache_dir,
                    image_tag="s1-arm64-sdk:qualification",
                    contract=contract,
                    repository=repo,
                    is_fork=is_fork,
                    ref_name="refs/pull/999/merge",
                    event_name="pull_request",
                )
                self.assertFalse(res["saved"])
                self.assertEqual(res["reason"], "untrusted_or_fork_repository")
                self.assertFalse((cache_dir / "sdk-provenance.json").exists())
                self.assertFalse((cache_dir / "s1-arm64-sdk.tar.zst").exists())

    def test_buildkit_log_parser_and_summary_separation(self) -> None:
        sample_log = "\n".join(
            [
                "#21 [trickle 9/9] RUN cargo pgrx package",
                "#22 [react 4/4] RUN cargo build",
                "#23 [mdm 5/5] RUN cargo pgrx package",
                "#22 85.97 Finished `release` profile [optimized] target(s) in 1m 25s",
                "#22 DONE 86.5s",
                "#21 0.50 Updating crates.io index",
                "#21 90.00 Compiling pg_trickle v0.109.0 (/build)",
                "#21 290.00 Finished `release` profile [optimized] target(s) in 4m 50s",
                "#21 DONE 292.0s",
                "#23 DONE 135.0s",
                "#24 [stage-4 1/2] FROM postgres",
                "#24 CACHED",
            ]
        )
        parsed = s1_build_cache.parse_buildkit_log(sample_log)
        self.assertEqual(parsed["stage_seconds"]["react"], 86.5)
        self.assertEqual(parsed["stage_seconds"]["trickle"], 292.0)
        self.assertEqual(parsed["stage_seconds"]["mdm"], 135.0)
        self.assertEqual(parsed["cached_steps"], 1)
        self.assertEqual(parsed["executed_steps"], 3)
        self.assertEqual(parsed["trickle_breakdown"]["deps_and_fetch_seconds"], 89.5)
        self.assertEqual(parsed["trickle_breakdown"]["crate_compile_and_link_seconds"], 200.0)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ev = root / "evidence"
            qual = root / "qualification"
            (ev).mkdir()
            (qual / "candidate-300").mkdir(parents=True)
            log_path = ev / "build-candidate.log"
            metrics_path = ev / "build-candidate-metrics.json"
            s1_build_cache.run_measured_build(
                phase="candidate",
                cmd=["python3", "-c", "print('#1 [trickle 1/1] RUN ok\\n#1 DONE 1.2s')"],
                log_path=log_path,
                metrics_path=metrics_path,
            )
            (ev / "sdk-cache-status.json").write_text(
                json.dumps({"status": "warm_cache_verified", "cache_hit": True, "restore_seconds": 12.5}),
                encoding="utf-8",
            )
            (qual / "candidate-300/summary.json").write_text(
                json.dumps({"cases_per_minute": 44.2, "due_p95_seconds": 62.5, "peak_memory_bytes": 1914368000, "admissions": 300, "s1_result": "PASS_OWNER_APPROVED_FLOOR"}),
                encoding="utf-8",
            )
            summary = s1_build_cache.summarize_run(
                evidence_dir=ev,
                qualification_dir=qual,
                output_path=ev / "build-timings.json",
            )
            self.assertIn("candidate", summary["build_phases"])
            self.assertEqual(summary["workload_execution"]["candidate-300"]["cases_per_minute"], 44.2)
            self.assertEqual(summary["workload_execution"]["candidate-300"]["due_p95_seconds"], 62.5)
            self.assertEqual(summary["build_options"]["s1_cargo_build_jobs"], 4)

    def test_run_measured_build_failure_and_cold_save_summary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ev = root / "evidence"
            qual = root / "qualification"
            ev.mkdir()
            (qual / "control-300").mkdir(parents=True)
            sdk_metrics = ev / "build-sdk-metrics.json"
            s1_build_cache.run_measured_build(
                phase="sdk",
                cmd=["python3", "-c", "print('#1 [sdk 1/1] RUN ok\\n#1 DONE 2.5s')"],
                log_path=ev / "build-sdk.log",
                metrics_path=sdk_metrics,
            )
            fail_metrics = ev / "build-control-metrics.json"
            with self.assertRaisesRegex(RuntimeError, "failed with exit code 2"):
                s1_build_cache.run_measured_build(
                    phase="control",
                    cmd=["python3", "-c", "import sys; sys.exit(2)"],
                    log_path=ev / "build-control.log",
                    metrics_path=fail_metrics,
                )
            recorded = json.loads(fail_metrics.read_text(encoding="utf-8"))
            self.assertEqual(recorded["exit_code"], 2)
            self.assertGreaterEqual(recorded["wall_seconds"], 0.0)

            (ev / "sdk-cache-status.json").write_text(
                json.dumps({"status": "cold_miss", "cache_hit": False, "cache_save": {"saved": True, "save_seconds": 9.5}}),
                encoding="utf-8",
            )
            (qual / "control-300/summary.json").write_text(
                json.dumps({"cases_per_minute": 24.5, "due_p95_seconds": 89.3, "peak_memory_bytes": 1804480512, "admissions": 300, "s1_result": "BASELINE_COMPLETE"}),
                encoding="utf-8",
            )
            summary = s1_build_cache.summarize_run(
                evidence_dir=ev,
                qualification_dir=qual,
                output_path=ev / "build-timings.json",
            )
            self.assertAlmostEqual(
                summary["total_build_seconds"],
                round(summary["build_phases"]["sdk"]["wall_seconds"] + recorded["wall_seconds"] + 9.5, 3),
                places=3,
            )
            self.assertEqual(summary["workload_execution"]["control-300"]["s1_result"], "BASELINE_COMPLETE")


if __name__ == "__main__":
    unittest.main()

"""Synthetic source-build orchestration tests; no compiler is invoked."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import build_exploratory_package as builder


class ExploratoryBuildTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        (builder.ROOT / "target").mkdir(exist_ok=True)

    def test_harness_rejects_changed_head_and_dirty_script(self):
        for head, dirty in (("b" * 40, " M scripts/run_exploratory_rag_pair.py"), ("c" * 40, "")):
            with self.subTest(head=head, dirty=dirty), \
                    mock.patch.object(builder.subprocess, "run", side_effect=[
                        subprocess.CompletedProcess([], 0, stdout=head),
                        subprocess.CompletedProcess([], 0, stdout=dirty)]):
                with self.assertRaisesRegex(ValueError, "clean pinned commit"):
                    builder.check_harness("b" * 40, builder.ROOT / "target/attempt")

    def test_build_records_clean_source_and_rejects_existing_attempt(self):
        commit, harness = "a" * 40, "b" * 40
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory(dir=builder.ROOT / "target") as directory:
            source, output = Path(src).resolve(), Path(directory) / "attempt"
            (source / ".cargo").mkdir()
            (source / ".cargo/config.toml").write_text("[build]\njobs=1\n")
            pg_config = Path(directory) / "pg_config"
            pg_config.write_bytes(b"test pg_config")
            build_env = []
            def run(command, **kwargs):
                if command[:3] == ["git", "rev-parse", "HEAD"]:
                    return subprocess.CompletedProcess(command, 0, stdout=harness if kwargs["cwd"] == builder.ROOT else commit)
                if command[0] == "git":
                    return subprocess.CompletedProcess(command, 0, stdout="")
                if command[0] == "rustc" or command in (["cargo", "--version"], ["cargo", "pgrx", "--version"]):
                    return subprocess.CompletedProcess(command, 0, stdout="tool version")
                if command[-1] == "--version":
                    return subprocess.CompletedProcess(command, 0, stdout="PostgreSQL 18.6")
                build_env.append(kwargs["env"])
                kwargs["stdout"].write("build log\n")
                return subprocess.CompletedProcess(command, 0)
            env = {"GITHUB_ACTIONS": "true", "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1",
                   "CARGO_BUILD_RUSTFLAGS": "-C opt-level=0", "RUSTFLAGS": "-C opt-level=0",
                   "CFLAGS": "-O0", "CARGO_HOME": "/untrusted/cargo-home"}
            with mock.patch.dict(os.environ, env), mock.patch.object(builder.subprocess, "run", side_effect=run), \
                    mock.patch.object(builder.candidate_provenance, "emit_provenance") as emit, \
                    mock.patch.object(builder.candidate_provenance, "verify_provenance", return_value={"payload_digest": "c" * 64}):
                package = builder.build(source, commit, pg_config, output, harness)
                with self.assertRaises(FileExistsError):
                    builder.build(source, commit, pg_config, output, harness)
            self.assertEqual(package, output / "target/release/pg_trickle-pg18")
            self.assertEqual(emit.call_args.kwargs["require_clean_repo"], source)
            status = json.loads((output / "status.json").read_text())
            self.assertEqual(status["status"], "built")
            self.assertEqual(status["harness_commit"], harness)
            self.assertEqual(status["tool_versions"]["cargo-pgrx"], "tool version")
            self.assertIn("config.toml", status["source_cargo_config"])
            self.assertEqual(build_env[0]["CARGO_HOME"], str(output.resolve() / "cargo-home"))
            for key in ("CARGO_BUILD_RUSTFLAGS", "RUSTFLAGS", "CFLAGS"):
                self.assertNotIn(key, build_env[0])
            self.assertFalse(status["release_qualification"])
            self.assertEqual((output / "build.log").read_text(), "build log\n")

    def test_ancestor_cargo_config_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            source = root / "source"
            source.mkdir()
            (root / ".cargo").mkdir()
            (root / ".cargo/config.toml").write_text("[build]\nrustflags = ['-Copt-level=0']\n")
            with self.assertRaisesRegex(ValueError, "ancestor Cargo config"):
                builder.cargo_config_hashes(source)

    def test_dirty_source_fails_before_build_and_is_retained(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory(dir=builder.ROOT / "target") as directory:
            output = Path(directory) / "attempt"
            env = {"GITHUB_ACTIONS": "true", "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1"}
            def run(command, **kwargs):
                if command[:3] == ["git", "rev-parse", "HEAD"]:
                    return subprocess.CompletedProcess(command, 0, stdout="b" * 40 if kwargs["cwd"] == builder.ROOT else "a" * 40)
                if command[0] == "git":
                    return subprocess.CompletedProcess(command, 0, stdout=" M src/lib.rs" if kwargs["cwd"] != builder.ROOT else "")
                self.fail("build ran with a dirty source")
            with mock.patch.dict(os.environ, env), mock.patch.object(builder.subprocess, "run", side_effect=run):
                with self.assertRaisesRegex(ValueError, "not fresh and clean"):
                    builder.build(Path(src), "a" * 40, Path("/usr/bin/pg_config"), output, "b" * 40)
            self.assertEqual(json.loads((output / "status.json").read_text())["status"], "failed")

    def test_first_failed_build_log_and_status_are_retained(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory(dir=builder.ROOT / "target") as directory:
            source, output = Path(src).resolve(), Path(directory) / "attempt"
            pg_config = Path(directory) / "pg_config"
            pg_config.write_bytes(b"test pg_config")
            env = {"GITHUB_ACTIONS": "true", "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1"}
            def run(command, **kwargs):
                if command[:3] == ["git", "rev-parse", "HEAD"]:
                    return subprocess.CompletedProcess(command, 0, stdout="b" * 40 if kwargs["cwd"] == builder.ROOT else "a" * 40)
                if command[0] == "git":
                    return subprocess.CompletedProcess(command, 0, stdout="")
                if command[0] == "rustc" or command in (["cargo", "--version"], ["cargo", "pgrx", "--version"]):
                    return subprocess.CompletedProcess(command, 0, stdout="tool version")
                if command[-1] == "--version":
                    return subprocess.CompletedProcess(command, 0, stdout="PostgreSQL 18.6")
                kwargs["stdout"].write("first attempt failed\n")
                raise subprocess.CalledProcessError(1, command)
            with mock.patch.dict(os.environ, env), mock.patch.object(builder.subprocess, "run", side_effect=run), \
                    mock.patch.object(builder.candidate_provenance, "emit_provenance") as emit:
                with self.assertRaises(subprocess.CalledProcessError):
                    builder.build(source, "a" * 40, pg_config, output, "b" * 40)
            emit.assert_not_called()
            self.assertEqual((output / "build.log").read_text(), "first attempt failed\n")
            self.assertEqual(json.loads((output / "status.json").read_text())["status"], "failed")


if __name__ == "__main__":
    unittest.main()

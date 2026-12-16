"""Synthetic source-build orchestration tests; no compiler is invoked."""

import json
import hashlib
import os
import shutil
import subprocess
import sys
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
            (source / "scripts").mkdir()
            (source / "scripts/gen_test_schema.py").write_text("print('generated schema')\n")
            pg_config = Path(directory) / "pg_config"
            pg_config.write_bytes(b"test pg_config")
            build_env = []
            def run(command, **kwargs):
                if command[:3] == ["git", "rev-parse", "HEAD"]:
                    return subprocess.CompletedProcess(command, 0, stdout=harness if kwargs["cwd"] == builder.ROOT else commit)
                if command[:3] == ["git", "ls-files", "--stage"]:
                    return subprocess.CompletedProcess(command, 0, stdout="100644 " + "d" * 40 + " 0\tscripts/gen_test_schema.py")
                if command[0] == "git":
                    return subprocess.CompletedProcess(command, 0, stdout="")
                if command[0] == sys.executable:
                    return subprocess.CompletedProcess(command, 0, stdout=b"generated schema\n")
                if command[0] == "rustc" or command in (["cargo", "--version"], ["cargo", "pgrx", "--version"]):
                    return subprocess.CompletedProcess(command, 0, stdout="tool version")
                if command[-1] == "--version":
                    return subprocess.CompletedProcess(command, 0, stdout="PostgreSQL 18.6")
                build_env.append(kwargs["env"])
                generated = source / "tests/generated/schema.rs"
                generated.parent.mkdir(parents=True)
                generated.write_bytes(b"generated schema\n")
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
            self.assertEqual(status["generated_schema"], {"path": "tests/generated/schema.rs",
                "sha256": hashlib.sha256(b"generated schema\n").hexdigest()})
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

    def test_post_build_allows_only_exact_verified_generated_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory).resolve()
            subprocess.run(["git", "init", "-q", str(source)], check=True)
            (source / "scripts").mkdir()
            (source / ".gitignore").write_text("tests/generated/*\n")
            (source / "scripts/gen_test_schema.py").write_text("print('generated schema')\n")
            subprocess.run(["git", "add", "."], cwd=source, check=True)
            subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                            "commit", "-qm", "fixture"], cwd=source, check=True)
            commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=source, check=True,
                                    text=True, stdout=subprocess.PIPE).stdout.strip()
            self.assertIsNone(builder.check_source(source, commit))
            generated = source / "tests/generated/schema.rs"
            generated.parent.mkdir(parents=True)
            generated.write_text("generated schema\n")
            with self.assertRaisesRegex(ValueError, "not fresh and clean"):
                builder.check_source(source, commit)
            result = builder.check_source(source, commit, after_build=True)
            self.assertEqual(result, {"path": "tests/generated/schema.rs",
                                      "sha256": hashlib.sha256(generated.read_bytes()).hexdigest()})
            nested = generated.parent / "nested"
            subprocess.run(["git", "init", "-q", str(nested)], check=True)
            with self.assertRaisesRegex(ValueError, "nested"):
                builder.check_source(source, commit, after_build=True)
            generated.unlink()
            with self.assertRaisesRegex(ValueError, "not fresh and clean"):
                builder.check_source(source, commit)
            generated.write_text("generated schema\n")
            shutil.rmtree(nested)
            subprocess.run(["git", "worktree", "add", "--detach", str(nested), "HEAD"],
                           cwd=source, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            with self.assertRaisesRegex(ValueError, "nested"):
                builder.check_source(source, commit, after_build=True)
            generated.unlink()
            with self.assertRaisesRegex(ValueError, "not fresh and clean"):
                builder.check_source(source, commit)
            generated.write_text("generated schema\n")
            subprocess.run(["git", "worktree", "remove", "--force", str(nested)],
                           cwd=source, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            extra = generated.parent / "other.tmp"
            extra.write_text("unexpected")
            with self.assertRaisesRegex(ValueError, "other.tmp"):
                builder.check_source(source, commit, after_build=True)
            extra.unlink()
            generated.write_text("different\n")
            with self.assertRaisesRegex(ValueError, "does not match"):
                builder.check_source(source, commit, after_build=True)
            generated.unlink()
            generated.symlink_to(source / ".gitignore")
            with self.assertRaisesRegex(ValueError, "symlink"):
                builder.check_source(source, commit, after_build=True)

    def test_generated_schema_verification_rechecks_tracked_source(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory).resolve()
            subprocess.run(["git", "init", "-q", str(source)], check=True)
            (source / "scripts").mkdir()
            (source / ".gitignore").write_text("tests/generated/schema.rs\n")
            (source / "tracked.txt").write_text("before\n")
            (source / "scripts/gen_test_schema.py").write_text(
                "from pathlib import Path\nPath('tracked.txt').write_text('after\\n')\nprint('schema')\n")
            subprocess.run(["git", "add", "."], cwd=source, check=True)
            subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                            "commit", "-qm", "fixture"], cwd=source, check=True)
            commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=source, check=True,
                                    text=True, stdout=subprocess.PIPE).stdout.strip()
            generated = source / "tests/generated/schema.rs"
            generated.parent.mkdir(parents=True)
            generated.write_text("schema\n")
            with self.assertRaisesRegex(ValueError, "tracked.txt"):
                builder.check_source(source, commit, after_build=True)

    def test_tracked_generator_symlink_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            source = root / "source"
            source.mkdir()
            subprocess.run(["git", "init", "-q", str(source)], check=True)
            (source / "scripts").mkdir()
            (source / ".gitignore").write_text("tests/generated/schema.rs\n")
            external = root / "external.py"
            external.write_text("print('schema')\n")
            (source / "scripts/gen_test_schema.py").symlink_to(external)
            subprocess.run(["git", "add", "."], cwd=source, check=True)
            subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                            "commit", "-qm", "fixture"], cwd=source, check=True)
            commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=source, check=True,
                                    text=True, stdout=subprocess.PIPE).stdout.strip()
            generated = source / "tests/generated/schema.rs"
            generated.parent.mkdir(parents=True)
            generated.write_text("schema\n")
            with self.assertRaisesRegex(ValueError, "not a regular source file"):
                builder.check_source(source, commit, after_build=True)

    def test_hidden_index_flags_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory).resolve()
            subprocess.run(["git", "init", "-q", str(source)], check=True)
            tracked = source / "tracked.txt"
            tracked.write_text("before\n")
            subprocess.run(["git", "add", "."], cwd=source, check=True)
            subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                            "commit", "-qm", "fixture"], cwd=source, check=True)
            commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=source, check=True,
                                    text=True, stdout=subprocess.PIPE).stdout.strip()
            for flag, unflag in (("--assume-unchanged", "--no-assume-unchanged"),
                                 ("--skip-worktree", "--no-skip-worktree")):
                with self.subTest(flag=flag):
                    subprocess.run(["git", "update-index", flag, "tracked.txt"], cwd=source, check=True)
                    tracked.write_text("after\n")
                    for after_build in (False, True):
                        with self.assertRaisesRegex(ValueError, "index has unsupported flags"):
                            builder.check_source(source, commit, after_build=after_build)
                    subprocess.run(["git", "update-index", unflag, "tracked.txt"], cwd=source, check=True)
                    tracked.write_text("before\n")

    def test_generated_schema_cannot_change_during_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory).resolve()
            subprocess.run(["git", "init", "-q", str(source)], check=True)
            (source / "scripts").mkdir()
            (source / ".gitignore").write_text("tests/generated/schema.rs\n")
            (source / "scripts/gen_test_schema.py").write_text(
                "from pathlib import Path\nPath('tests/generated/schema.rs').write_text('schema\\n')\nprint('schema')\n")
            subprocess.run(["git", "add", "."], cwd=source, check=True)
            subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                            "commit", "-qm", "fixture"], cwd=source, check=True)
            commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=source, check=True,
                                    text=True, stdout=subprocess.PIPE).stdout.strip()
            generated = source / "tests/generated/schema.rs"
            generated.parent.mkdir(parents=True)
            generated.write_text("different\n")
            with self.assertRaisesRegex(ValueError, "changed during verification"):
                builder.check_source(source, commit, after_build=True)

    def test_dirty_source_fails_before_build_and_is_retained(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory(dir=builder.ROOT / "target") as directory:
            output = Path(directory) / "attempt"
            env = {"GITHUB_ACTIONS": "true", "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1"}
            def run(command, **kwargs):
                if command[:3] == ["git", "rev-parse", "HEAD"]:
                    return subprocess.CompletedProcess(command, 0, stdout="b" * 40 if kwargs["cwd"] == builder.ROOT else "a" * 40)
                if command[:3] == ["git", "ls-files", "-v"]:
                    return subprocess.CompletedProcess(command, 0, stdout="H src/lib.rs\0")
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

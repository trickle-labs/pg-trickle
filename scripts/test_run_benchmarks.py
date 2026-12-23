import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class BenchmarkRunnerTests(unittest.TestCase):
    @unittest.skipIf(os.name == "nt", "benchmark runner uses Unix shell and preload")
    def test_uses_cargo_executable_outside_release_deps(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            project = root / "project"
            (project / "scripts").mkdir(parents=True)
            (project / "scripts/pg_stub.c").write_text("void test_stub(void) {}\n")
            (project / "Cargo.toml").write_text('[package]\nname="fixture"\nversion="0.1.0"\n')
            (project / "Cargo.lock").write_text('version = 3\n[[package]]\nname = "criterion"\nversion = "0.5.1"\n')
            target = project / "target"
            target.mkdir()
            stub = target / ("libpg_stub.dylib" if os.uname().sysname == "Darwin" else "libpg_stub.so")
            bindir = root / "bin"
            bindir.mkdir()
            cargo = bindir / "cargo"
            cargo.write_text('#!/bin/sh\ncat "$FAKE_CARGO_MESSAGES"\nexit "${FAKE_CARGO_STATUS:-0}"\n')
            cargo.chmod(0o755)
            executable = root / "build path" / "diff-bench"
            executable.parent.mkdir()
            executable.write_text('#!/bin/sh\nprintf "%s\\n" "$PWD" "$0" "${LD_PRELOAD:-${DYLD_INSERT_LIBRARIES:-}}" "$@" > "$BENCH_ARGS"\n')
            executable.chmod(0o755)
            messages = root / "messages.jsonl"
            messages.write_text(json.dumps({"reason": "compiler-artifact", "target": {"name": "diff_operators", "kind": ["bench"]}, "executable": str(executable)}) + "\n")
            exec_dir = root / "shared execution"
            args_file = exec_dir / "args"
            manifest = root / "build.json"
            env = dict(
                os.environ,
                PATH=f"{bindir}:{os.environ['PATH']}",
                BENCH_PROJECT_DIR=str(project),
                BENCH_EXEC_DIR=str(exec_dir),
                BENCH_BINARY_MANIFEST=str(manifest),
                CARGO_TARGET_DIR=str(target),
                FAKE_CARGO_MESSAGES=str(messages),
                BENCH_ARGS=str(args_file),
            )
            runner = Path(__file__).with_name("run_benchmarks.sh")
            result = subprocess.run(
                ["bash", str(runner), "diff_operators", "--", "--sample-size", "10"],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            expected_preload = str(exec_dir / stub.name) if sys.platform.startswith("linux") else ""
            self.assertEqual(
                args_file.read_text().splitlines(),
                [str(exec_dir), "./diff_operators", expected_preload, "--bench", "--sample-size", "10"],
            )
            build = json.loads(manifest.read_text())
            self.assertEqual(build["preload_library"]["sha256"], hashlib.sha256(stub.read_bytes()).hexdigest())
            self.assertEqual(build["binaries"]["diff_operators"]["sha256"], hashlib.sha256(executable.read_bytes()).hexdigest())
            if sys.platform.startswith("linux"):
                taskset = bindir / "taskset"
                taskset.write_text(
                    '#!/bin/sh\nprintf "%s\\n" "$@" > "$TASKSET_ARGS"\nshift 2\nexec "$@"\n'
                )
                taskset.chmod(0o755)
                taskset_args = root / "taskset-args"
                pinned_args = exec_dir / "pinned-args"
                pinned_env = dict(
                    env,
                    BENCH_ARGS=str(pinned_args),
                    BENCH_CPU_AFFINITY="2",
                    TASKSET_ARGS=str(taskset_args),
                )
                result = subprocess.run(
                    ["bash", str(runner), "diff_operators", "--", "--sample-size", "10"],
                    env=pinned_env,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(taskset_args.read_text().splitlines()[:2], ["--cpu-list", "2"])
                self.assertEqual(
                    pinned_args.read_text().splitlines(),
                    [str(exec_dir), "./diff_operators", expected_preload, "--bench", "--sample-size", "10"],
                )
            messages.write_text("")
            missing_env = dict(env, BENCH_BINARY_MANIFEST="")
            result = subprocess.run(["bash", str(runner), "diff_operators"], env=missing_env, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Could not find benchmark binary", result.stderr)
            messages.write_text(json.dumps({"reason": "compiler-message", "message": {"rendered": "compiler error detail\n"}}) + "\n")
            failed_env = dict(env, FAKE_CARGO_STATUS="7")
            result = subprocess.run(["bash", str(runner), "diff_operators"], env=failed_env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 7)
            self.assertIn("compiler error detail", result.stderr)


if __name__ == "__main__":
    unittest.main()

"""Exercise the standalone unit wrapper without requiring an ARM machine."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


TARGET = "aarch64-unknown-linux-gnu"
FLAGS = "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS"


@unittest.skipUnless(sys.platform == "linux" and shutil.which("cc"), "requires Linux cc")
class UnitLinkerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        scripts = self.root / "scripts"
        scripts.mkdir()
        for name in ("run_unit_tests.sh", "pg_stub.c"):
            shutil.copy(Path(__file__).with_name(name), scripts)
        self.lld = self.root / "lib" / "rustlib" / TARGET / "bin/gcc-ld/ld.lld"
        self.lld.parent.mkdir(parents=True)
        self.executable(self.lld, "exit 1")
        self.executable(self.root / "uname", 'if [ "$1" = -m ]; then echo "$ARCH"; else echo Linux; fi')
        self.executable(
            self.root / "rustc",
            'if [ "$1" = -vV ]; then echo "host: $HOST"; else pwd; fi',
        )
        self.executable(self.root / "cargo-nextest", "exit 1")
        self.executable(
            self.root / "cargo",
            'test -f "$LD_PRELOAD" || exit 2\n'
            'echo "flags=${' + FLAGS + '-unset}"\n'
            'echo "args=$*"',
        )

    @staticmethod
    def executable(path, body):
        path.write_text("#!/bin/sh\n" + body + "\n")
        path.chmod(0o755)

    def run_wrapper(self, **overrides):
        env = {
            "PATH": f"{self.root}:{os.environ['PATH']}",
            "ARCH": "aarch64",
            "HOST": TARGET,
            **overrides,
        }
        return subprocess.check_output(
            ["bash", "scripts/run_unit_tests.sh", "pg18", "test_get_current_table_ref_non_scan"],
            cwd=self.root, env=env, text=True, stderr=subprocess.STDOUT,
        )

    def test_native_arm64_prefers_bundled_lld_and_keeps_filter(self):
        output = self.run_wrapper()
        self.assertIn(f"flags=-Clink-arg=-B{self.lld.parent} -Clink-arg=-fuse-ld=lld", output)
        self.assertIn("args=test --lib --features pg18 test_get_current_table_ref_non_scan -- --test-threads=1", output)
        output = self.run_wrapper(USE_NEXTEST="1")
        self.assertIn("-Clink-arg=-fuse-ld=lld", output)
        self.assertIn("args=nextest run --lib --features pg18 test_get_current_table_ref_non_scan", output)

    def test_other_targets_and_overrides_keep_their_linker(self):
        for env in (
            {"ARCH": "x86_64"},
            {"HOST": "aarch64-unknown-linux-musl"},
            {"CARGO_BUILD_TARGET": "x86_64-unknown-linux-gnu"},
            {"RUSTFLAGS": ""},
            {"CARGO_ENCODED_RUSTFLAGS": "-Cdebuginfo=1"},
            {"CARGO_BUILD_RUSTFLAGS": "-Cdebuginfo=1"},
            {"CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER": "clang"},
        ):
            with self.subTest(env=env):
                self.assertIn("flags=unset", self.run_wrapper(**env))
        self.assertIn("flags=custom", self.run_wrapper(**{FLAGS: "custom"}))

    def test_missing_lld_reports_fallback(self):
        self.lld.unlink()
        output = self.run_wrapper()
        self.assertIn("Bundled LLD unavailable", output)
        self.assertIn("flags=unset", output)

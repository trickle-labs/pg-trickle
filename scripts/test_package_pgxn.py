"""Exercise source selection and publication without contacting PGXN."""

import hashlib
import os
import subprocess
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from package_pgxn import NAME, build

SCRIPTS = Path(__file__).resolve().parent
SHA = "a" * 40
TAG = "v0.109.0"
ROOT = "pg_trickle-0.109.0"
SUPPORTED = "sql/pg_trickle--0.106.1--0.109.0.sql"


def git(command, **kwargs):
    if command[1] == "rev-parse":
        return SHA
    if command[1] == "ls-tree":
        paths = [
            "src/lib.rs", "vendor/pgrx-pg-sys/Cargo.toml", "vendor/pgrx-pg-sys/src/submodules/panic.rs", SUPPORTED, f"sql/{NAME}",
            f"sql/archive/migrations/{NAME}", "sql/pg_trickle--0.109.0--0.110.0.sql",
            "sql/archive/pg_trickle--0.110.0.sql",
        ]
        return "\n".join(paths)
    path = command[2].removeprefix(SHA + ":")
    return {
        "META.json": b'{"name":"pg_trickle","version":"0.109.0","provides":{"pg_trickle":{"version":"0.109.0"}}}',
        "docs/upgrade-support-manifest.json": b'{"supported_source_versions":["0.106.1"]}',
        "Cargo.toml": b"[package]\nname = \"pg_trickle\"\n\n[[bench]]\nname = \"refresh_bench\"\nharness = false\n\n[[bench]]\nname = \"pgvector_bench\"\n",
    }.get(path, path.encode())


class PgxnTests(unittest.TestCase):
    @patch("package_pgxn.subprocess.check_output", git)
    def test_versioned_sources_and_guard(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            with self.assertRaisesRegex(ValueError, "qualified commit"):
                build(TAG, "b" * 40)
            with self.assertRaisesRegex(ValueError, "metadata"):
                build("v0.110.0", SHA)
            with ZipFile(build(TAG, SHA)) as archive:
                self.assertEqual(archive.comment, SHA.encode())
                sql = [name for name in archive.namelist() if "/sql/" in name]
                self.assertCountEqual(sql, [
                    f"{ROOT}/{SUPPORTED}", f"{ROOT}/sql/{NAME}",
                    f"{ROOT}/sql/archive/pg_trickle--0.109.0.sql",
                ])
                for name in ["Makefile", "Cargo.lock", "scripts/gen_test_schema.py", "vendor/pgrx-pg-sys/Cargo.toml", "vendor/pgrx-pg-sys/src/submodules/panic.rs"]:
                    self.assertTrue(archive.read(f"{ROOT}/{name}"))
                manifest = archive.read(f"{ROOT}/Cargo.toml").decode()
                self.assertIn("autobenches = false", manifest)
                self.assertNotIn("[[bench]]", manifest)
                self.assertFalse(any(name.startswith(f"{ROOT}/benches/") for name in archive.namelist()))
                self.assertFalse(any(name.startswith(f"{ROOT}/benchmarks/") for name in archive.namelist()))

    def test_missing_supported_path(self):
        def missing(command, **kwargs):
            value = git(command, **kwargs)
            return value.replace(SUPPORTED, "") if command[1] == "ls-tree" else value

        with patch("package_pgxn.subprocess.check_output", missing):
            with self.assertRaisesRegex(ValueError, "migration path"):
                build(TAG, SHA)

    def test_upload_checks_local_and_remote_bytes(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            Path(f"{ROOT}.zip").write_bytes(b"verified")
            digest = hashlib.sha256(b"verified").hexdigest()
            curl = Path("curl")
            curl.write_text("""#!/bin/sh
set -eu
args="$*"
while [ "$1" != -o ]; do shift; done
case "$args" in
  *manager.pgxn.org*) echo posted >> uploads; echo 303 ;;
  *--retry*) printf %s "$AFTER" > "$2" ;;
  *) printf %s "$BEFORE" > "$2"; echo "$STATUS" ;;
esac
""")
            curl.chmod(0o755)
            for status, before, checksum, after, ok, posted in [
                ("200", "verified", digest, "", True, False),
                ("200", "conflict", digest, "", False, False),
                ("503", "", digest, "", False, False),
                ("404", "", "0" * 64, "", False, False),
                ("404", "", digest, "wrong", False, True),
                ("404", "", digest, "verified", True, True),
            ]:
                with self.subTest(status=status, before=before, after=after):
                    uploads = Path("uploads")
                    uploads.unlink(missing_ok=True)
                    result = subprocess.run(
                        ["bash", str(SCRIPTS / "publish_pgxn.sh"), TAG, checksum],
                        env=dict(PATH=f"{directory}:{os.environ['PATH']}", STATUS=status, BEFORE=before,
                                 AFTER=after, PGXN_USERNAME="fixture", PGXN_PASSWORD="fixture"),
                        capture_output=True,
                    )
                    self.assertEqual(result.returncode == 0, ok, result)
                    self.assertEqual(uploads.read_text() if uploads.exists() else "", "posted\n" if posted else "")

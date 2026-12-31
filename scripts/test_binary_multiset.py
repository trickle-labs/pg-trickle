"""Standalone binary COPY verifier checks. Discovered by the CI script suite."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import random
import select
import signal
import struct
import subprocess
import tempfile
import unittest

TOOL = Path(__file__).resolve().parent / "binary-multiset"
HEADER = b"PGCOPY\n\xff\r\n\0" + bytes(8)
END = b"\xff\xff"


def dataset(rows):
    data = bytearray(HEADER)
    for row in rows:
        data.extend(struct.pack(">h", len(row)))
        for field in row:
            if field is None:
                data.extend(struct.pack(">i", -1))
            else:
                data.extend(struct.pack(">i", len(field)) + field)
    return bytes(data) + END


class BinaryMultiset(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.normal = Path(tmp.name) / "verify"
        cls.inject = Path(tmp.name) / "faults"
        for target, out in [("build", cls.normal), ("faults", cls.inject)]:
            subprocess.run(["make", target, f"OUT={out}"], cwd=TOOL, check=True)
        cls.identity = dict(schema=1, tool="binary-multiset/1.0",
                            source_sha256=sha256((TOOL / "verify.c").read_bytes()).hexdigest())

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.root = self.path / "scratch"
        self.root.mkdir(mode=0o700)
        self.sentinel = self.root / ".binary-multiset-old"
        self.sentinel.write_bytes(b"keep")
        self.left = self.path / "left"
        self.right = self.path / "right"
        self.left.write_bytes(dataset([(b"x",)] * 4))
        self.right.write_bytes(self.left.read_bytes())

    def tearDown(self):
        self.assertEqual(self.sentinel.read_bytes(), b"keep")
        self.assertEqual(list(self.root.iterdir()), [self.sentinel])

    def args(self, *opts, fields=1, root=None, fault=None):
        return [self.inject if fault else self.normal, "--fields", str(fields),
                "--scratch", root or self.root, *map(str, opts), self.left, self.right]

    def invoke(self, code, *opts, fault=None, **kwargs):
        proc = subprocess.run(self.args(*opts, fault=fault, **kwargs),
                              env=dict(os.environ, FAULT=fault or ""), timeout=10,
                              capture_output=True)
        self.assertEqual(proc.returncode, code, (proc.stdout, proc.stderr))
        self.assertNotIn(b"runtime error:", proc.stderr)
        self.assertNotIn(b"Sanitizer", proc.stderr)
        if code < 0:
            self.assertEqual(proc.stdout, b"")
            return
        result = json.loads(proc.stdout)
        for key, value in self.identity.items():
            self.assertEqual(result[key], "fault-test" if fault and key == "tool" else value)
        self.assertEqual(result["outcome"], ["equal", "unequal", "invalid", "failure"][code])
        if code >= 2:
            self.assertTrue(proc.stderr)
            self.assertTrue(result["error"])
            self.assertNotIn("missing", result)
        else:
            self.assertFalse(proc.stderr)
        return result

    def compare(self, left, right, fields=1, arena=32, record=32):
        # Independent oracle over logical Python tuples, including None.
        a, b = Counter(left), Counter(right)
        data = dataset(left), dataset(right)
        self.left.write_bytes(data[0])
        self.right.write_bytes(data[1])
        out = self.invoke(int(a != b), "--arena", arena, "--record", record, fields=fields)
        self.assertEqual(out["missing"], sum((a - b).values()))
        self.assertEqual(out["extra"], sum((b - a).values()))
        self.assertEqual(out["fields"], fields)
        self.assertEqual(out["limits"], dict(arena=arena, record=record, runs=64,
                                            file=3 << 30, scratch_bytes=6 << 30))
        self.assertEqual(out["scratch_bytes"], sum(map(len, data)) - 42 + 4 * (len(left) + len(right)))
        for side, rows, raw in zip(("left", "right"), (left, right), data):
            self.assertEqual(out[side]["rows"], len(rows))
            self.assertEqual(out[side]["bytes"], len(raw))
            self.assertEqual(out[side]["sha256"], sha256(raw).hexdigest())
            self.assertTrue((1 <= out[side]["runs"] <= 64) if rows else out[side]["runs"] == 0)
        return out

    def test_regressions(self):
        x, y, z = (b"x",), (b"y",), (b"\x00\xff",)
        wide = (b"a" * 25 + b"x",)
        cases = [
            ([], []), ([], [x]), ([x], []), ([x, y], [x, y]), ([x, y], [y, x]),
            ([x, y, x], [x, x, y]), ([x, x], [x]), ([x], [x, x]),
            ([x, x, y], [z, z]), ([x, y, y, z], [x, x, z]), ([(None,)], [(b"",)]),
            ([wide], [(b"a" * 25 + b"y",)]), ([x], [(b"x\0",)]), ([z], [z]),
            ([x] * 20 + [y], [y] + [x] * 20), ([x] * 20, [x] * 18),
            ([x, wide, x], [wide, x, x]), ([wide] * 64, [wide] * 64),
        ]
        for i, (a, b) in enumerate(cases):
            with self.subTest(i=i):
                out = self.compare(a, b)
                if i == 16:
                    self.assertEqual((out["left"]["runs"], out["right"]["runs"]), (3, 2))
                if i == 17:
                    self.assertEqual(out["left"]["runs"], 64)
        self.compare([(b"ab", b"c")], [(b"a", b"bc")], 2)
        self.compare([(None, b"")], [(b"", None)], 2)

    def test_seeded_oracle(self):
        rng = random.Random(1857)
        for i in range(40):
            fields = rng.randint(1, 3)
            values = [None, b"", b"\x00\xff"] + [rng.randbytes(n) for n in range(1, 7)]
            pool = [tuple(rng.choices(values, k=fields)) for _ in range(7)]
            left = rng.choices(pool, k=rng.randrange(1, 25))
            right = list(left) if i % 2 else rng.choices(pool, k=rng.randrange(25))
            rng.shuffle(right)
            for arena in (32, 73, 512):
                with self.subTest(i=i, arena=arena):
                    self.compare(left, right, fields, arena)

    def test_framing(self):
        valid = dataset([(b"a\0",), (None,)])
        self.left.write_bytes(valid)
        invalid = [valid[:n] for n in range(len(valid))]
        invalid.extend([b"X" + valid[1:], valid + b"\0", valid + valid,
                        valid[:-2] + b"\xff\xfe", dataset([()]), dataset([(None, None)]),
                        HEADER + b"\0\1" + struct.pack(">i", -2) + END,
                        HEADER + b"\0\1" + struct.pack(">i", 2**31 - 1) + END,
                        dataset([(b"a" * 27,)])])
        for pos in (11, 14, 18):
            invalid.append(valid[:pos] + b"\x01" + valid[pos + 1:])
        for i, data in enumerate(invalid):
            with self.subTest(i=i):
                self.right.write_bytes(data)
                self.assertEqual(self.invoke(2, "--record", 32)["phase"], "right")
        self.left.write_bytes(dataset([(b"x" * 5, None)]))
        self.invoke(2, "--record", 11, fields=2)

    def test_limits(self):
        for option in ("--record", "--arena", "--runs", "--file", "--scratch-bytes"):
            for bad in ("", "0", "+1", "-2", "1x", "18446744073709551616"):
                with self.subTest(option=option, bad=bad):
                    self.invoke(2, option, bad)
        for fields in ("0", "32768", "abc"):
            self.invoke(2, fields=fields)
        for args in [("--fields", 1), ("--bogus", 1), ("--record", 5),
                     ("--arena", 16), ("--runs", 65), ("--arena", 67108865),
                     ("--record", 1048577), ("--file", 3221225473),
                     ("--scratch-bytes", 6442450945)]:
            self.invoke(2, *args)
        self.invoke(3, "--arena", 7, "--record", 7, "--runs", 3)
        self.invoke(3, "--file", 48)
        self.invoke(3, "--scratch-bytes", 87)
        out = self.invoke(0, "--file", 49, "--scratch-bytes", 88)
        self.assertEqual(out["scratch_bytes"], 88)
        self.left.write_bytes(dataset([(None,)] * 6))
        self.invoke(3, "--file", 57)  # 57 input bytes, 60 spill bytes.

    def test_help_version(self):
        self.assertIn(b"--scratch", subprocess.check_output([self.normal, "--help"]))
        self.assertEqual(json.loads(subprocess.check_output([self.normal, "--version"])),
                         self.identity)
        self.assertEqual(subprocess.run([self.normal], capture_output=True).returncode, 2)

    def test_paths(self):
        link = self.path / "link"
        link.symlink_to(self.root)
        self.invoke(3, root=link)
        self.invoke(3, root=self.path / "absent")
        self.invoke(3, root=self.left)
        self.root.chmod(0o755)
        self.invoke(2)
        self.root.chmod(0o700)
        self.right.unlink()
        self.invoke(3)
        self.right.mkdir()
        self.invoke(2)

    def test_failures(self):
        for fault in ("alloc", "short", "full", "sync", "read", "run-read", "permission",
                      "corrupt", "truncate", "collision", "replace"):
            with self.subTest(fault=fault):
                self.invoke(3, "--arena", 7, "--record", 7, fault=fault)
                if fault in ("collision", "replace"):
                    (other,) = set(self.root.iterdir()) - {self.sentinel}
                    self.assertEqual(other.read_bytes(), b"keep")
                    other.unlink()
                self.assertEqual(list(self.root.iterdir()), [self.sentinel])
        self.invoke(-signal.SIGTERM, fault="generate")
        self.invoke(-signal.SIGINT, fault="merge")

    def test_result_write(self):
        for fault in ("partial", "output"):
            p = subprocess.run(self.args(fault=fault), env=dict(os.environ, FAULT=fault),
                               capture_output=True, timeout=10)
            self.assertEqual(p.returncode, 3)
            with self.assertRaises(json.JSONDecodeError):
                json.loads(p.stdout)
            self.assertIn(b"result", p.stderr)

    def test_concurrent(self):
        # Hold both invocations at their first spill in the same private root.
        children = []
        try:
            for _ in range(2):
                p = subprocess.Popen(self.args(fault=True), env=dict(os.environ, FAULT="pause"),
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE)
                children.append(p)
                self.assertTrue(select.select([p.stderr], [], [], 10)[0])
                self.assertEqual(p.stderr.readline(), b"ready\n")
            self.assertEqual(list(self.root.iterdir()), [self.sentinel])
            for p in children:
                stdout, stderr = p.communicate(b"g", timeout=10)
                self.assertEqual((p.returncode, stderr), (0, b""))
                result = json.loads(stdout)
                self.assertEqual(result["tool"], "fault-test")
                self.assertEqual(result["outcome"], "equal")
        finally:
            for p in children:
                if p.poll() is None:
                    p.kill()
                    p.communicate()


def load_tests(loader, tests, pattern):
    if tests.countTestCases() < 9:
        raise RuntimeError("missing binary multiset test coverage")
    return tests


if __name__ == "__main__":
    unittest.main()

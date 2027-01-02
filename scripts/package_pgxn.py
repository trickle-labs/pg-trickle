"""Build a reproducible PGXN distribution from a checked-out release commit."""

import json
import re
import subprocess
import sys
from pathlib import Path
from zipfile import ZipFile, ZipInfo

from check_upgrade_boundary import EDGE, NAME, version


def pgxn_manifest(data: bytes) -> bytes:
    output = []
    in_bench = False
    removed = 0
    for line in data.decode().splitlines():
        # PGXN builds the extension, so omit Cargo's benchmark targets and sources.
        if line == "[[bench]]":
            in_bench = True
            removed += 1
            continue
        if line.startswith("["):
            in_bench = False
        if not in_bench:
            output.append(line)
            if line == "[package]":
                output.append("autobenches = false")
    if not removed:
        raise ValueError("Cargo.toml has no benchmark targets to exclude")
    return ("\n".join(output) + "\n").encode()


def build(tag: str, commit: str) -> Path:
    if not re.fullmatch(r"v\d+\.\d+\.\d+", tag):
        raise ValueError("expected a release version tag")
    if subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() != commit:
        raise ValueError("checkout does not match the qualified commit")
    current = tag[1:]

    def blob(path: str) -> bytes:
        return subprocess.check_output(["git", "show", f"{commit}:{path}"])

    meta = json.loads(blob("META.json"))
    if (meta["name"], meta["version"], meta["provides"]["pg_trickle"]["version"]) != (
        "pg_trickle", current, current
    ):
        raise ValueError("PGXN metadata does not match the release")

    # Read selected tree blobs directly because export-ignore omits build inputs.
    files = {
        ".cargo/config.toml", "Cargo.toml", "Cargo.lock", "build.rs", "pg_trickle.control",
        "META.json", "README.md", "INSTALL.md", "LICENSE", "CHANGELOG.md",
        "scripts/gen_test_schema.py", f"sql/archive/pg_trickle--{current}.sql", f"sql/{NAME}",
    }
    paths = subprocess.check_output(
        ["git", "ls-tree", "-r", "--name-only", commit, "src", "verification", "sql", "vendor/pgrx-pg-sys"], text=True
    )
    reachable = {current}
    edges = []
    for path in paths.splitlines():
        if not path.startswith("sql/"):
            files.add(path)
        elif Path(path).parent == Path("sql") and (edge := EDGE.fullmatch(Path(path).name)):
            if version(edge[1]) < version(edge[2]) <= version(current):
                files.add(path)
                edges.append(edge.groups())
    for source, target in sorted(edges, key=lambda pair: version(pair[1]), reverse=True):
        if target in reachable:
            reachable.add(source)
    policy = json.loads(blob("docs/upgrade-support-manifest.json"))
    if not set(policy["supported_source_versions"]) <= reachable:
        raise ValueError("missing supported migration path")

    name = f"pg_trickle-{current}"
    archive = Path(f"{name}.zip")
    with ZipFile(archive, "x") as output:
        output.comment = commit.encode("ascii")
        for path in sorted(files | {"Makefile"}):
            if path == "Makefile":
                data = Path(__file__).with_name("pgxn.mk").read_bytes()
            elif path == "Cargo.toml":
                data = pgxn_manifest(blob(path))
            else:
                data = blob(path)
            # Fixed timestamps and stored bytes make the reviewed checksum portable.
            entry = ZipInfo(f"{name}/{path}")
            entry.external_attr = 0o100644 << 16
            output.writestr(entry, data)
    return archive


if __name__ == "__main__":
    print(build(*sys.argv[1:]))

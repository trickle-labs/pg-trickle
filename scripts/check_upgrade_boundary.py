#!/usr/bin/env python3
"""Check the active upgrade graph and its packaged rejection guard."""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NAME = "pg_trickle--0.106.0--0.106.1.sql"
EDGE = re.compile(r"pg_trickle--(\d+\.\d+\.\d+)--(\d+\.\d+\.\d+)\.sql$")


def version(value):
    return tuple(map(int, value.split(".")))


def check(directory):
    policy = json.loads((ROOT / "docs/upgrade-support-manifest.json").read_text())
    cutoff = version(policy["source_version_lower_bound"])
    sources = policy["supported_source_versions"]
    release = json.loads((ROOT / "tests/release/v0.109.0-qualification.json").read_text())
    if (not sources or len(sources) != len(set(sources))
            or any(version(source) < cutoff for source in sources)
            or not set(release["source_versions"]).issubset(sources)):
        raise ValueError("support manifest conflicts with the release qualification sources")
    current = version(json.loads((ROOT / "META.json").read_text())["version"])
    edges = []
    for path in directory.glob("pg_trickle--*--*.sql"):
        match = EDGE.fullmatch(path.name)
        if match and version(match[2]) > current:
            raise ValueError(f"future migration in the active package: {path.name} (use sql/deferred/)")
        if match and version(match[1]) < cutoff <= version(match[2]):
            edges.append(path.name)
    if edges != [NAME]:
        raise ValueError(f"unexpected boundary-crossing edges: {sorted(edges)}")
    expected = (ROOT / "sql" / NAME).read_bytes()
    if (directory / NAME).read_bytes() != expected:
        raise ValueError(f"boundary guard differs from source: {directory / NAME}")
    if b"RAISE EXCEPTION" not in expected or b"minimum supported source is 0.106.1" not in expected:
        raise ValueError("boundary guard does not explicitly reject the old source")
    historical = (ROOT / "sql/archive/migrations" / NAME).read_text()
    if "INSERT INTO pgtrickle.pgt_schema_version" not in historical:
        raise ValueError("historical migration is missing")


if __name__ == "__main__":
    check(Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "sql")
    print("upgrade boundary contract passed")

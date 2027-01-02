#!/usr/bin/env python3
"""Validate and expand one exploratory RAG selector into coordinates."""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

VERSIONS = ("0.8.7", "1.0.0")
ROW_COUNTS = (10_000, 100_000)
DIMENSIONS = (384, 768, 1536)
SHA = re.compile(r"[0-9a-f]{40}\Z")


def plan(job_spec: str, workflow_sha: str) -> dict:
    fields = job_spec.split("|")
    mode = fields[0]
    if mode == "exploratory-rag-pair" and len(fields) == 7:
        harness, baseline, candidate, version, rows_text, dimensions_text = fields[1:]
        if version not in VERSIONS or not rows_text.isdecimal() or not dimensions_text.isdecimal():
            raise ValueError("unsupported exploratory RAG coordinates")
        rows, dimensions = int(rows_text), int(dimensions_text)
        if rows not in ROW_COUNTS or dimensions not in DIMENSIONS:
            raise ValueError("unsupported exploratory RAG coordinates")
        coordinates = [{"pgvector": version, "rows": rows, "dimensions": dimensions}]
        mode = "single"
    elif mode == "exploratory-rag-matrix" and len(fields) == 4:
        harness, baseline, candidate = fields[1:]
        coordinates = [{"pgvector": version, "rows": rows, "dimensions": dimensions}
                       for version in VERSIONS for rows in ROW_COUNTS for dimensions in DIMENSIONS]
        mode = "matrix"
    else:
        raise ValueError("invalid exploratory RAG selector")

    if not all(SHA.fullmatch(value) for value in (workflow_sha, harness, baseline, candidate)):
        raise ValueError("revisions must be full lowercase commit SHAs")
    if harness != workflow_sha:
        raise ValueError("harness revision must equal the dispatched workflow revision")
    if baseline == candidate:
        raise ValueError("baseline and candidate revisions must differ")
    return {"mode": mode, "harness": harness, "baseline": baseline,
            "candidate": candidate, "coordinates": coordinates}


def write_github_output(path: Path, result: dict) -> None:
    values = {"mode": result["mode"], "harness": result["harness"],
              "baseline": result["baseline"], "candidate": result["candidate"],
              "coordinates": json.dumps(result["coordinates"], separators=(",", ":"))}
    with path.open("a", encoding="utf-8") as output:
        for name, value in values.items():
            output.write(f"{name}={value}\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job_spec")
    parser.add_argument("--workflow-sha", required=True)
    parser.add_argument("--github-output", type=Path)
    args = parser.parse_args()
    try:
        result = plan(args.job_spec, args.workflow_sha)
        if args.github_output:
            write_github_output(args.github_output, result)
        else:
            print(json.dumps(result, separators=(",", ":")))
    except (OSError, ValueError) as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

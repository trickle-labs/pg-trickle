"""Remove only exact cases verified later in the same installed-image job."""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def exclusions(version, plan, direct):
    if version not in {"0.8.7", "1.0.0"} or plan not in {"full", "bounded"} or direct not in {"true", "false"}:
        raise ValueError("invalid pgvector selection")
    if plan == "bounded" or (version == "0.8.7" and direct == "false"):
        return ""
    # Same manifest as run_release_pgvector_suite, which requires exactly one
    # first-attempt pass per ID. The independent single-thread drift stays.
    contract = json.loads((ROOT / "tests/release/v0.109.0-qualification.json").read_text())
    suite = next(item for item in contract["required_suites"] if item["id"] == f"pgvector-{version}")
    clauses = []
    for case in suite["required_cases"]:
        binary, name = case.split("::", 1)
        if binary in {"e2e_pgvector_tests", "e2e_pgvector_hybrid_tests", "e2e_pgvector_revision_tests"}:
            clauses.append(f" & not (binary(={binary}) & test(={name}))")
    return "".join(clauses)


if __name__ == "__main__":
    print(exclusions(*sys.argv[1:]))

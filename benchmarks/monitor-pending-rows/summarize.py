#!/usr/bin/env python3
"""Summarize raw pgbench latency logs for the pending-row probe."""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path


def percentile(values: list[int], fraction: float) -> int:
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def read_samples(path: Path) -> list[int]:
    samples = []
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = line.split()
        if len(fields) != 6:
            raise ValueError(f"unexpected pgbench log row in {path}: {line}")
        samples.append(int(fields[2]))
    if not samples:
        raise ValueError(f"no raw pgbench latency samples found in {path}")
    return samples


def main() -> int:
    root = Path(sys.argv[1])
    summary: dict[str, dict[str, dict[str, int]]] = {}
    for revision in ("baseline", "candidate"):
        summary[revision] = {}
        for case in ("small", "large"):
            logs = sorted((root / revision).glob(f"{case}-*-raw*"))
            trials = [read_samples(path) for path in logs]
            values = [sample for trial in trials for sample in trial]
            if not values:
                raise ValueError(f"no {case} samples found for {revision}")
            summary[revision][case] = {
                "samples": len(values),
                "p50_us": percentile(values, 0.50),
                "p95_us": percentile(values, 0.95),
                "trials": [
                    {
                        "samples": len(trial),
                        "p50_us": percentile(trial, 0.50),
                        "p95_us": percentile(trial, 0.95),
                    }
                    for trial in trials
                ],
            }
    output = root / "summary.json"
    output.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(output.read_text(encoding="utf-8"), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

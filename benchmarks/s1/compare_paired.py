"""Evaluate exactly three complete, predetermined same-runner S1 pairs."""

import argparse
import json
import math
import statistics
from pathlib import Path

from check_result import check_result


def compare_rates(main_rates, candidate_rates):
    assert len(main_rates) == len(candidate_rates) == 3, "three complete pairs required"
    assert all(math.isfinite(x) and x > 0 for x in [*main_rates, *candidate_rates]), "invalid rate"
    main_median = statistics.median(main_rates)
    candidate_median = statistics.median(candidate_rates)
    return {
        "main_cases_per_minute": main_rates,
        "candidate_cases_per_minute": candidate_rates,
        "main_median": main_median,
        "candidate_median": candidate_median,
        "minimum_relative_rate": 0.90,
        "relative_rate": candidate_median / main_median,
        "relative_pass": candidate_median >= 0.90 * main_median,
    }


def load_run(root, image, baseline):
    bounded = json.loads((root / "bounded-run.json").read_text())
    observed = json.loads((root / "results/observations.json").read_text())
    progress = [json.loads(line) for line in
                (root / "results/churn-progress.jsonl").read_text().splitlines()]
    assert bounded["image"] == image, "paired run image mismatch"
    return check_result(bounded, observed, progress, baseline=baseline, scope="merge")


def compare(root, evidence, main_image, candidate_image):
    main_sha = (evidence / "control-commit.txt").read_text().strip()
    candidate_sha = (evidence / "candidate-commit.txt").read_text().strip()
    assert main_sha != candidate_sha, "paired comparison needs distinct source commits"
    errors = []
    rates = {"main": [], "candidate": []}
    for pair in range(1, 4):
        for label, image in (("main", main_image), ("candidate", candidate_image)):
            name = f"paired-{pair}-{label}"
            try:
                result = load_run(root / name, image, baseline=(label == "main"))
                rates[label].append(result["cases_per_minute"])
            except (AssertionError, OSError, ValueError, KeyError) as exc:
                errors.append({"run": name, "error": str(exc)})
    report = {
        "main_sha": main_sha,
        "candidate_sha": candidate_sha,
        "main_image": main_image,
        "candidate_image": candidate_image,
        "errors": errors,
        "passed": False,
    }
    if not errors:
        report.update(compare_rates(rates["main"], rates["candidate"]))
        report["passed"] = report["relative_pass"]
    (evidence / "paired-summary.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))
    assert report["passed"], "paired S1 qualification failed"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("main_image")
    parser.add_argument("candidate_image")
    args = parser.parse_args()
    compare(args.root, args.evidence, args.main_image, args.candidate_image)
